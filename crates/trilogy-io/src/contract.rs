//! What Trilogy may ask a source for, and how that ask is honored.
//!
//! Rust has no signature introspection, so a source declares what it pushes
//! down with [`Source::pushdown`](crate::Source::pushdown). Everything it does
//! not claim is enforced on the output stream by [`apply`], exactly as the
//! python wrapper does -- the contract is always honored either way.

use std::collections::BTreeMap;
use std::fmt;

use arrow::datatypes::{Date32Type, TimestampMicrosecondType};
use arrow_cast::parse::Parser;
use serde_json::Value;

use crate::error::{Error, Result};

/// 2 added `--request` (the whole request as one encoded value), `--contract`
/// and static arguments. Matches `trilogy.io.contract.CONTRACT_VERSION`; a
/// consumer learns a source's version before it sends anything newer (see
/// docs/script_io.md).
pub const CONTRACT_VERSION: u32 = 2;

/// Carries a request as base64url JSON: what a plain flag cannot spell exactly.
pub const REQUEST_FLAG: &str = "--request";
/// Prints `{"contract":N}` and exits, without running the source.
pub const CONTRACT_FLAG: &str = "--contract";

/// A contract field a source can take ownership of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Field {
    Limit,
    Columns,
    Filters,
    OrderBy,
    Since,
    Partition,
}

impl Field {
    pub fn as_str(&self) -> &'static str {
        match self {
            Field::Limit => "limit",
            Field::Columns => "columns",
            Field::Filters => "filters",
            Field::OrderBy => "order_by",
            Field::Since => "since",
            Field::Partition => "partition",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    In,
    NotIn,
    Like,
}

impl Op {
    fn parse(raw: &str) -> Option<Op> {
        let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        Some(match normalized.to_ascii_lowercase().as_str() {
            "=" => Op::Eq,
            "!=" => Op::NotEq,
            "<" => Op::Lt,
            "<=" => Op::LtEq,
            ">" => Op::Gt,
            ">=" => Op::GtEq,
            "in" => Op::In,
            "not in" => Op::NotIn,
            "like" => Op::Like,
            _ => return None,
        })
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Op::Eq => "=",
            Op::NotEq => "!=",
            Op::Lt => "<",
            Op::LtEq => "<=",
            Op::Gt => ">",
            Op::GtEq => ">=",
            Op::In => "in",
            Op::NotIn => "not in",
            Op::Like => "like",
        }
    }
}

/// What a filter's value is. JSON alone cannot tell a date from a string, so
/// an encoded request states it beside the value; a plain `--filter` implies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    Bool,
    Int,
    Float,
    Date,
    Datetime,
    String,
}

impl ValueType {
    fn parse(raw: &str) -> Option<ValueType> {
        Some(match raw {
            "bool" => ValueType::Bool,
            "int" => ValueType::Int,
            "float" => ValueType::Float,
            "date" => ValueType::Date,
            "datetime" => ValueType::Datetime,
            "string" => ValueType::String,
            _ => return None,
        })
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ValueType::Bool => "bool",
            ValueType::Int => "int",
            ValueType::Float => "float",
            ValueType::Date => "date",
            ValueType::Datetime => "datetime",
            ValueType::String => "string",
        }
    }

    /// The type a plain flag's JSON-or-bare-word value implies; a list is its
    /// first element's.
    pub fn of(value: &Value) -> ValueType {
        match value {
            Value::Bool(_) => ValueType::Bool,
            Value::Number(n) if n.is_i64() || n.is_u64() => ValueType::Int,
            Value::Number(_) => ValueType::Float,
            Value::Array(items) => items.first().map_or(ValueType::String, ValueType::of),
            _ => ValueType::String,
        }
    }

    fn admits(&self, value: &Value) -> bool {
        match self {
            ValueType::Bool => value.is_boolean(),
            ValueType::Int => value.is_i64() || value.is_u64(),
            ValueType::Float => value.is_number(),
            ValueType::Date => value
                .as_str()
                .is_some_and(|text| Date32Type::parse(text).is_some()),
            ValueType::Datetime => value
                .as_str()
                .is_some_and(|text| TimestampMicrosecondType::parse(text).is_some()),
            ValueType::String => value.is_string(),
        }
    }
}

/// `value` holds a date or datetime as its ISO 8601 string; `value_type` says
/// which it is.
#[derive(Debug, Clone, PartialEq)]
pub struct Filter {
    pub column: String,
    pub op: Op,
    pub value: Value,
    pub value_type: ValueType,
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}", self.column, self.op.as_str(), self.value)
    }
}

impl Filter {
    /// Parses `<column> <op> <value>`, the same wire form the python side reads.
    ///
    /// The value is JSON first -- so numbers, lists and null work -- and a bare
    /// word falls back to a string.
    pub fn parse(text: &str) -> Result<Filter> {
        let text = text.trim();
        let (column, rest) = split_identifier(text)
            .ok_or_else(|| Error::contract(format!("Could not parse filter {text:?}")))?;
        let (op_text, value_text) = split_operator(rest)
            .ok_or_else(|| Error::contract(format!("Could not parse filter {text:?}")))?;
        let op = Op::parse(op_text)
            .ok_or_else(|| Error::contract(format!("Unsupported filter operator {op_text:?}")))?;
        let value = parse_value(value_text.trim());
        Ok(Filter {
            column: column.to_string(),
            op,
            value_type: ValueType::of(&value),
            value,
        })
    }
}

impl Filter {
    /// One of an envelope's `filters`: `{"column", "op", "value"}`, the value
    /// as `{"type", "value"}`.
    pub fn from_wire(payload: &Value) -> Result<Filter> {
        let object = exact_keys(payload, &["column", "op", "value"], "a filter")?;
        let column = match object["column"].as_str() {
            Some(column) if !column.is_empty() => column.to_string(),
            _ => return Err(Error::contract("a filter's column must be a string")),
        };
        let op = Op::parse(object["op"].as_str().unwrap_or_default()).ok_or_else(|| {
            Error::contract(format!("Unsupported filter operator {}", object["op"]))
        })?;
        let (value_type, value) = read_typed_value(&object["value"])?;
        Ok(Filter {
            column,
            op,
            value,
            value_type,
        })
    }
}

fn exact_keys<'a>(
    payload: &'a Value,
    keys: &[&str],
    what: &str,
) -> Result<&'a serde_json::Map<String, Value>> {
    payload
        .as_object()
        .filter(|o| o.len() == keys.len() && keys.iter().all(|k| o.contains_key(*k)))
        .ok_or_else(|| {
            Error::contract(format!(
                "{what} is a JSON object with exactly {}, got {payload}",
                keys.join(", ")
            ))
        })
}

fn read_typed_value(payload: &Value) -> Result<(ValueType, Value)> {
    let object = exact_keys(payload, &["type", "value"], "a value")?;
    let kind = object["type"]
        .as_str()
        .and_then(ValueType::parse)
        .ok_or_else(|| Error::contract(format!("Unknown value type {}", object["type"])))?;
    let raw = &object["value"];
    let items: Vec<&Value> = match raw {
        Value::Array(items) => items.iter().collect(),
        single => vec![single],
    };
    match items.into_iter().find(|item| !kind.admits(item)) {
        Some(item) => Err(Error::contract(format!(
            "{item} is not of type {}",
            kind.as_str()
        ))),
        None => Ok((kind, raw.clone())),
    }
}

const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Unpadded (or padded) base64url, then JSON: the `--request` value form.
pub fn decode_b64(token: &str) -> Result<Value> {
    let invalid = || {
        Error::contract(format!(
            "{REQUEST_FLAG} value {token:?} is not base64url JSON"
        ))
    };
    let mut bits: u32 = 0;
    let mut count = 0;
    let mut bytes = Vec::with_capacity(token.len() * 3 / 4);
    for c in token.trim_end_matches('=').bytes() {
        let index = BASE64URL.iter().position(|b| *b == c).ok_or_else(invalid)?;
        bits = (bits << 6) | index as u32;
        count += 6;
        if count >= 8 {
            count -= 8;
            bytes.push((bits >> count) as u8);
            bits &= (1 << count) - 1;
        }
    }
    let text = String::from_utf8(bytes).map_err(|_| invalid())?;
    serde_json::from_str(&text).map_err(|_| invalid())
}

fn strings(value: &Value, name: &str) -> Result<Vec<String>> {
    value
        .as_array()
        .and_then(|items| {
            items
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()
        })
        .ok_or_else(|| Error::contract(format!("{name} must be a list of strings, got {value}")))
}

fn items<'a>(value: &'a Value, name: &str) -> Result<&'a Vec<Value>> {
    value
        .as_array()
        .ok_or_else(|| Error::contract(format!("{name} must be a list, got {value}")))
}

fn sort_from_wire(payload: &Value) -> Result<Sort> {
    let object = exact_keys(payload, &["column", "descending"], "a sort")?;
    match (object["column"].as_str(), object["descending"].as_bool()) {
        (Some(column), Some(descending)) => Ok(Sort {
            column: column.to_string(),
            descending,
        }),
        _ => Err(Error::contract(format!(
            "a sort is a column and a direction, got {payload}"
        ))),
    }
}

fn partition_from_wire(value: &Value) -> Result<BTreeMap<String, String>> {
    value
        .as_object()
        .and_then(|object| {
            object
                .iter()
                .map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
                .collect::<Option<BTreeMap<_, _>>>()
        })
        .ok_or_else(|| {
            Error::contract(format!(
                "partition must map strings to strings, got {value}"
            ))
        })
}

const REQUEST_KEYS: [&str; 8] = [
    "v",
    "args",
    "limit",
    "columns",
    "filters",
    "order_by",
    "since",
    "partition",
];

/// A `--request` value. A key this contract does not know is refused, not
/// skipped: the consumer checked the source's version before writing it.
pub fn decode_request(token: &str) -> Result<SourceRequest> {
    let payload = decode_b64(token)?;
    let object = payload.as_object().ok_or_else(|| {
        Error::contract(format!(
            "{REQUEST_FLAG} carries a JSON object, got {payload}"
        ))
    })?;
    let version = object
        .get("v")
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::contract(format!("{REQUEST_FLAG} must state its version as `v`")))?;
    let unknown: Vec<&str> = object
        .keys()
        .map(String::as_str)
        .filter(|key| !REQUEST_KEYS.contains(key))
        .collect();
    if version > u64::from(CONTRACT_VERSION) || !unknown.is_empty() {
        let detail = if unknown.is_empty() {
            String::new()
        } else {
            format!(" (unknown: {})", unknown.join(", "))
        };
        let speaks = format!("this source speaks contract {CONTRACT_VERSION}");
        return Err(Error::contract(format!(
            "{REQUEST_FLAG} is written for contract {version}{detail}; {speaks}"
        )));
    }
    let mut request = SourceRequest::default();
    for (key, value) in object {
        match key.as_str() {
            "args" => request.args = strings(value, "args")?,
            "limit" => {
                request.limit = Some(value.as_u64().map(|n| n as usize).ok_or_else(|| {
                    Error::contract(format!("limit must be a non-negative integer, got {value}"))
                })?)
            }
            "columns" => request.columns = Some(strings(value, "columns")?),
            "filters" => {
                request.filters = items(value, "filters")?
                    .iter()
                    .map(Filter::from_wire)
                    .collect::<Result<Vec<_>>>()?
            }
            "order_by" => {
                request.order_by = items(value, "order_by")?
                    .iter()
                    .map(sort_from_wire)
                    .collect::<Result<Vec<_>>>()?
            }
            "since" => {
                request.since = Some(value.as_str().map(str::to_string).ok_or_else(|| {
                    Error::contract(format!("since must be a string, got {value}"))
                })?)
            }
            "partition" => request.partition = partition_from_wire(value)?,
            _ => {}
        }
    }
    Ok(request)
}

fn give<T>(slot: &mut T, value: T, name: &str, unset: impl Fn(&T) -> bool) -> Result<()> {
    if unset(&value) {
        return Ok(());
    }
    if !unset(slot) {
        return Err(Error::contract(format!("{name} is given more than once")));
    }
    *slot = value;
    Ok(())
}

/// One request from several spellings of it. Filters accumulate, as repeated
/// `--filter` does; any other field may be given once.
pub fn merge_requests(parts: Vec<SourceRequest>) -> Result<SourceRequest> {
    let mut merged = SourceRequest::default();
    for part in parts {
        merged.filters.extend(part.filters);
        give(&mut merged.limit, part.limit, "limit", Option::is_none)?;
        give(
            &mut merged.columns,
            part.columns,
            "columns",
            Option::is_none,
        )?;
        give(
            &mut merged.order_by,
            part.order_by,
            "order_by",
            Vec::is_empty,
        )?;
        give(&mut merged.since, part.since, "since", Option::is_none)?;
        give(
            &mut merged.partition,
            part.partition,
            "partition",
            BTreeMap::is_empty,
        )?;
        give(&mut merged.args, part.args, "args", Vec::is_empty)?;
    }
    Ok(merged)
}

/// A leading plain token: anything not shaped like a flag. A negative number
/// is not one; `-h` still reaches clap as a request for help.
fn is_static_token(token: &str) -> bool {
    !token.starts_with('-') || token.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
}

/// `(static args, contract flags)`: static arguments spelled plainly lead the
/// command line, up to the first flag.
pub fn split_static_args(argv: Vec<String>) -> (Vec<String>, Vec<String>) {
    let count = argv.iter().take_while(|t| is_static_token(t)).count();
    let mut args = argv;
    let rest = args.split_off(count);
    (args, rest)
}

fn split_identifier(text: &str) -> Option<(&str, &str)> {
    let end = text
        .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
        .unwrap_or(text.len());
    if end == 0 {
        return None;
    }
    let (column, rest) = text.split_at(end);
    if !column.starts_with(|c: char| c.is_alphabetic() || c == '_') {
        return None;
    }
    Some((column, rest))
}

fn split_operator(text: &str) -> Option<(&str, &str)> {
    let text = text.trim_start();
    let lowered = text.to_ascii_lowercase();
    // Longest first, so `<=` never matches as `<` and `not in` never as `in`.
    for candidate in ["not in", ">=", "<=", "!=", "like", "in", "=", ">", "<"] {
        if lowered.starts_with(candidate) {
            let (op, rest) = text.split_at(candidate.len());
            // A word operator must be followed by a break, or `internal = 1`
            // would parse its column as `int` with operator `in`.
            if candidate.chars().next().is_some_and(|c| c.is_alphabetic())
                && !rest.starts_with(|c: char| c.is_whitespace() || c == '[' || c == '(')
            {
                continue;
            }
            return Some((op, rest));
        }
    }
    None
}

fn parse_value(raw: &str) -> Value {
    serde_json::from_str(raw)
        .unwrap_or_else(|_| Value::String(raw.trim_matches(['\'', '"']).to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sort {
    pub column: String,
    pub descending: bool,
}

impl Sort {
    /// Parses `<column>` or `<column>:asc` / `<column>:desc`.
    pub fn parse(text: &str) -> Result<Sort> {
        let (column, direction) = match text.split_once(':') {
            Some((c, d)) => (c, d.trim().to_ascii_lowercase()),
            None => (text, "asc".to_string()),
        };
        let descending = match direction.as_str() {
            "asc" => false,
            "desc" => true,
            _ => {
                return Err(Error::contract(format!(
                    "Could not parse sort {text:?}. Expected '<column>' or '<column>:asc' / '<column>:desc'."
                )))
            }
        };
        Ok(Sort {
            column: column.trim().to_string(),
            descending,
        })
    }

    pub fn render(&self) -> String {
        format!(
            "{}:{}",
            self.column,
            if self.descending { "desc" } else { "asc" }
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SourceRequest {
    pub limit: Option<usize>,
    pub columns: Option<Vec<String>>,
    pub filters: Vec<Filter>,
    pub order_by: Vec<Sort>,
    pub since: Option<String>,
    pub partition: BTreeMap<String, String>,
    /// Static arguments (`file `x` args (...)`). Not a pushdown field: there
    /// is no fallback for them, so they are always handed over, and only to a
    /// source that opted in with [`Source::takes_args`](crate::Source::takes_args).
    pub args: Vec<String>,
}

impl SourceRequest {
    fn is_set(&self, field: Field) -> bool {
        match field {
            Field::Limit => self.limit.is_some(),
            Field::Columns => self.columns.is_some(),
            Field::Filters => !self.filters.is_empty(),
            Field::OrderBy => !self.order_by.is_empty(),
            Field::Since => self.since.is_some(),
            Field::Partition => !self.partition.is_empty(),
        }
    }

    fn clear(&mut self, field: Field) {
        match field {
            Field::Limit => self.limit = None,
            Field::Columns => self.columns = None,
            Field::Filters => self.filters.clear(),
            Field::OrderBy => self.order_by.clear(),
            Field::Since => self.since = None,
            Field::Partition => self.partition.clear(),
        }
    }

    /// The request as handed to a source: fields it does not own are blanked,
    /// so the fallback stays authoritative.
    pub fn withheld(&self, pushdown: &[Field]) -> SourceRequest {
        let mut request = self.clone();
        for field in [
            Field::Limit,
            Field::Columns,
            Field::Filters,
            Field::OrderBy,
            Field::Since,
            Field::Partition,
        ] {
            if !pushdown.contains(&field) {
                request.clear(field);
            }
        }
        request
    }
}

/// Narrow a declared pushdown to what is safe to hand over for this request.
///
/// `limit` only composes if it is applied last. A source that truncates to
/// `limit` rows and then has a filter applied -- or has its output sorted --
/// returns the wrong rows, so whenever narrowing or ordering is still enforced
/// locally the limit comes back to the fallback with it.
pub fn effective_pushdown(declared: &[Field], request: &SourceRequest) -> Vec<Field> {
    let local = |field: Field| request.is_set(field) && !declared.contains(&field);
    let narrowing_is_local = local(Field::Filters) || local(Field::OrderBy);
    declared
        .iter()
        .copied()
        .filter(|field| !(narrowing_is_local && *field == Field::Limit))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_operators_and_values() {
        assert_eq!(
            Filter::parse("i >= 5").unwrap(),
            Filter {
                column: "i".into(),
                op: Op::GtEq,
                value: Value::from(5),
                value_type: ValueType::Int,
            }
        );
        assert_eq!(
            Filter::parse("state = CA").unwrap().value,
            Value::from("CA")
        );
        assert_eq!(
            Filter::parse(r#"state = "CA""#).unwrap().value,
            Value::from("CA")
        );
        assert_eq!(Filter::parse("s NOT IN [1]").unwrap().op, Op::NotIn);
        assert_eq!(Filter::parse("s like n%").unwrap().value, Value::from("n%"));
        assert_eq!(
            Filter::parse(r#"state in ["CA","NY"]"#).unwrap().value,
            serde_json::json!(["CA", "NY"])
        );
    }

    /// Unpadded base64url of `json`, as the consumer writes a `--request`.
    fn token(json: serde_json::Value) -> String {
        let bytes = json.to_string().into_bytes();
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n = chunk.iter().fold(0u32, |acc, b| (acc << 8) | u32::from(*b))
                << (8 * (3 - chunk.len()));
            for i in 0..=chunk.len() {
                out.push(BASE64URL[((n >> (18 - 6 * i)) & 63) as usize] as char);
            }
        }
        out
    }

    #[test]
    fn decodes_a_request_exactly() {
        let request = decode_request(&token(serde_json::json!({
            "v": 2,
            "args": ["it's", "a b"],
            "limit": 4,
            "filters": [
                {"column": "label", "op": "not in",
                 "value": {"type": "string", "value": ["north side", "50%"]}},
                {"column": "day", "op": ">=",
                 "value": {"type": "date", "value": "2026-01-02"}},
            ],
            "order_by": [{"column": "id", "descending": true}],
        })))
        .unwrap();
        assert_eq!(request.args, vec!["it's", "a b"]);
        assert_eq!(request.limit, Some(4));
        assert_eq!(request.filters[0].op, Op::NotIn);
        assert_eq!(
            request.filters[0].value,
            serde_json::json!(["north side", "50%"])
        );
        assert_eq!(request.filters[1].value_type, ValueType::Date);
        assert_eq!(request.filters[1].value, Value::from("2026-01-02"));
        assert!(request.order_by[0].descending);
    }

    #[test]
    fn a_request_this_contract_cannot_read_is_refused() {
        let refused = |json| decode_request(&token(json)).is_err();
        assert!(refused(serde_json::json!({"v": 3})));
        assert!(refused(serde_json::json!({"v": 2, "later": 1})));
        assert!(refused(serde_json::json!({"limit": 1})));
        assert!(refused(serde_json::json!([1])));
        assert!(decode_request("not*base64").is_err());
    }

    #[test]
    fn a_value_must_match_its_stated_type() {
        let filter = |value| {
            Filter::from_wire(&serde_json::json!({"column": "a", "op": "=", "value": value}))
        };
        assert!(filter(serde_json::json!({"type": "int", "value": 1})).is_ok());
        assert!(filter(serde_json::json!({"type": "int", "value": "1"})).is_err());
        assert!(filter(serde_json::json!({"type": "date", "value": "tuesday"})).is_err());
        assert!(filter(serde_json::json!({"type": "uuid", "value": "x"})).is_err());
        assert!(filter(serde_json::json!(1)).is_err());
    }

    #[test]
    fn requests_merge_filters_and_refuse_a_field_given_twice() {
        let limited = SourceRequest {
            limit: Some(1),
            filters: vec![Filter::parse("a = 1").unwrap()],
            ..Default::default()
        };
        assert!(merge_requests(vec![limited.clone(), limited.clone()]).is_err());
        let filtered = SourceRequest {
            filters: vec![Filter::parse("b = 2").unwrap()],
            ..Default::default()
        };
        let merged = merge_requests(vec![limited, filtered]).unwrap();
        assert_eq!(merged.limit, Some(1));
        assert_eq!(merged.filters.len(), 2);
    }

    #[test]
    fn static_args_lead_until_the_first_flag() {
        let argv = ["USBEL", "-1", "-h", "--source", "x"]
            .map(String::from)
            .to_vec();
        let (args, rest) = split_static_args(argv);
        assert_eq!(args, vec!["USBEL", "-1"]);
        assert_eq!(rest, vec!["-h", "--source", "x"]);
    }

    #[test]
    fn a_column_starting_with_an_operator_word_still_parses() {
        let filter = Filter::parse("internal = 1").unwrap();
        assert_eq!(filter.column, "internal");
        assert_eq!(filter.op, Op::Eq);
    }

    #[test]
    fn rejects_garbage() {
        assert!(Filter::parse("this is not a filter").is_err());
        assert!(Filter::parse("").is_err());
    }

    #[test]
    fn limit_pushdown_is_withdrawn_when_filters_stay_local() {
        let request = SourceRequest {
            limit: Some(4),
            filters: vec![Filter::parse("state = CA").unwrap()],
            ..Default::default()
        };
        assert_eq!(effective_pushdown(&[Field::Limit], &request), vec![]);
        assert_eq!(
            effective_pushdown(&[Field::Limit, Field::Filters], &request),
            vec![Field::Limit, Field::Filters]
        );
        let plain = SourceRequest {
            limit: Some(4),
            ..Default::default()
        };
        assert_eq!(
            effective_pushdown(&[Field::Limit], &plain),
            vec![Field::Limit]
        );
    }

    #[test]
    fn parses_sorts() {
        assert_eq!(
            Sort::parse("id:desc").unwrap(),
            Sort {
                column: "id".into(),
                descending: true
            }
        );
        assert_eq!(
            Sort::parse("id").unwrap(),
            Sort {
                column: "id".into(),
                descending: false
            }
        );
        assert!(Sort::parse("id:sideways").is_err());
        assert_eq!(Sort::parse("id:desc").unwrap().render(), "id:desc");
    }

    #[test]
    fn a_local_ordering_also_keeps_the_limit_home() {
        let request = SourceRequest {
            limit: Some(4),
            order_by: vec![Sort {
                column: "id".into(),
                descending: true,
            }],
            ..Default::default()
        };
        assert_eq!(effective_pushdown(&[Field::Limit], &request), vec![]);
        assert_eq!(
            effective_pushdown(&[Field::Limit, Field::OrderBy], &request),
            vec![Field::Limit, Field::OrderBy]
        );
    }

    #[test]
    fn withheld_blanks_unowned_fields() {
        let request = SourceRequest {
            limit: Some(4),
            filters: vec![Filter::parse("state = CA").unwrap()],
            ..Default::default()
        };
        let handed = request.withheld(&[Field::Filters]);
        assert!(handed.limit.is_none());
        assert_eq!(handed.filters.len(), 1);
    }
}
