// The datatype model and its merge / compatibility rules. A port of
// `trilogy/core/models/core.py`; the python equality and hashing of each type
// is part of the contract (a trait compares equal to its base, an enum does
// not hash as one), so set and tuple membership are spelled out here.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScalarType {
    String,
    Bytes,
    Bool,
    Map,
    Number,
    Float,
    Double,
    Numeric,
    #[serde(rename = "int")]
    Integer,
    Bigint,
    Date,
    Datetime,
    Timestamp,
    Array,
    DatePart,
    Struct,
    Geography,
    Null,
    UnixSeconds,
    Unknown,
    Any,
}

impl ScalarType {
    pub fn as_str(&self) -> &'static str {
        match self {
            ScalarType::String => "string",
            ScalarType::Bytes => "bytes",
            ScalarType::Bool => "bool",
            ScalarType::Map => "map",
            ScalarType::Number => "number",
            ScalarType::Float => "float",
            ScalarType::Double => "double",
            ScalarType::Numeric => "numeric",
            ScalarType::Integer => "int",
            ScalarType::Bigint => "bigint",
            ScalarType::Date => "date",
            ScalarType::Datetime => "datetime",
            ScalarType::Timestamp => "timestamp",
            ScalarType::Array => "array",
            ScalarType::DatePart => "date_part",
            ScalarType::Struct => "struct",
            ScalarType::Geography => "geography",
            ScalarType::Null => "null",
            ScalarType::UnixSeconds => "unix_seconds",
            ScalarType::Unknown => "unknown",
            ScalarType::Any => "any",
        }
    }

    /// A type keyword as written; `decimal` and `list` are spelling aliases.
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text.to_ascii_lowercase().as_str() {
            "string" => ScalarType::String,
            "bytes" => ScalarType::Bytes,
            "bool" => ScalarType::Bool,
            "map" => ScalarType::Map,
            "number" => ScalarType::Number,
            "float" => ScalarType::Float,
            "double" => ScalarType::Double,
            "numeric" | "decimal" => ScalarType::Numeric,
            "int" => ScalarType::Integer,
            "bigint" => ScalarType::Bigint,
            "date" => ScalarType::Date,
            "datetime" => ScalarType::Datetime,
            "timestamp" => ScalarType::Timestamp,
            "array" | "list" => ScalarType::Array,
            "struct" => ScalarType::Struct,
            "geography" => ScalarType::Geography,
            "any" => ScalarType::Any,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StructField {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: DataType,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValueRange {
    pub min: Value,
    pub max: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DataType {
    Scalar {
        #[serde(rename = "type")]
        ty: ScalarType,
    },
    Numeric {
        precision: u32,
        scale: u32,
    },
    Trait {
        #[serde(rename = "type")]
        ty: Box<DataType>,
        traits: Vec<String>,
    },
    Array {
        value: Box<DataType>,
    },
    Map {
        key: Box<DataType>,
        value: Box<DataType>,
    },
    Struct {
        fields: Vec<StructField>,
    },
    Enum {
        #[serde(rename = "type")]
        ty: Box<DataType>,
        values: Vec<Value>,
    },
    Validated {
        #[serde(rename = "type")]
        ty: Box<DataType>,
        ranges: Vec<ValueRange>,
        pattern: Option<String>,
    },
}

pub const UNKNOWN: DataType = DataType::Scalar { ty: ScalarType::Unknown };
pub const INTEGER: DataType = DataType::Scalar { ty: ScalarType::Integer };
pub const FLOAT: DataType = DataType::Scalar { ty: ScalarType::Float };
pub const DOUBLE: DataType = DataType::Scalar { ty: ScalarType::Double };
pub const STRING: DataType = DataType::Scalar { ty: ScalarType::String };
pub const BOOL: DataType = DataType::Scalar { ty: ScalarType::Bool };
pub const DATE: DataType = DataType::Scalar { ty: ScalarType::Date };
pub const DATETIME: DataType = DataType::Scalar { ty: ScalarType::Datetime };
pub const TIMESTAMP: DataType = DataType::Scalar { ty: ScalarType::Timestamp };
pub const NULL: DataType = DataType::Scalar { ty: ScalarType::Null };
pub const NUMERIC: DataType = DataType::Scalar { ty: ScalarType::Numeric };
pub const GEOGRAPHY: DataType = DataType::Scalar { ty: ScalarType::Geography };

fn literal_text(value: &Value) -> String {
    match value {
        Value::String(s) => format!("'{s}'"),
        other => other.to_string(),
    }
}

impl fmt::Display for ValueRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.min.is_null() && self.min == self.max {
            return write!(f, "{}", literal_text(&self.min));
        }
        if !self.min.is_null() {
            write!(f, "{}", literal_text(&self.min))?;
        }
        write!(f, "..")?;
        if !self.max.is_null() {
            write!(f, "{}", literal_text(&self.max))?;
        }
        Ok(())
    }
}

/// The type as it is written in Trilogy source.
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Scalar { ty } => write!(f, "{}", ty.as_str()),
            DataType::Numeric { precision, scale } => write!(f, "numeric({precision},{scale})"),
            DataType::Trait { ty, traits } => {
                write!(f, "{ty}")?;
                traits.iter().try_for_each(|t| write!(f, "::{t}"))
            }
            DataType::Array { value } => write!(f, "list<{value}>"),
            DataType::Map { key, value } => write!(f, "map<{key},{value}>"),
            DataType::Struct { fields } => {
                let inner: Vec<String> =
                    fields.iter().map(|x| format!("{}:{}", x.name, x.ty)).collect();
                write!(f, "struct<{}>", inner.join(","))
            }
            DataType::Enum { ty, values } => {
                let inner: Vec<String> = values.iter().map(literal_text).collect();
                write!(f, "enum<{ty}>[{}]", inner.join(","))
            }
            DataType::Validated { ty, ranges, pattern } => match pattern {
                Some(pattern) => write!(f, "{ty}['{pattern}']"),
                None => {
                    let inner: Vec<String> = ranges.iter().map(|r| r.to_string()).collect();
                    write!(f, "{ty}[{}]", inner.join(","))
                }
            },
        }
    }
}

impl DataType {
    pub fn scalar(ty: ScalarType) -> Self {
        DataType::Scalar { ty }
    }

    pub fn array(value: DataType) -> Self {
        DataType::Array { value: Box::new(value) }
    }

    pub fn with_traits(ty: DataType, traits: &[&str]) -> Self {
        DataType::Trait {
            ty: Box::new(ty),
            traits: traits.iter().map(|x| x.to_string()).collect(),
        }
    }

    pub fn is_unknown(&self) -> bool {
        self.base_scalar() == ScalarType::Unknown
    }

    pub fn is_numeric_type(&self) -> bool {
        matches!(self, DataType::Numeric { .. })
    }

    /// python `.data_type`: one step to the base. A trait answers the type it
    /// wraps, which may itself be parameterized.
    pub fn data_type(&self) -> DataType {
        match self {
            DataType::Scalar { .. } => self.clone(),
            DataType::Numeric { .. } => NUMERIC,
            DataType::Trait { ty, .. } => (**ty).clone(),
            DataType::Array { .. } => DataType::scalar(ScalarType::Array),
            DataType::Map { .. } => DataType::scalar(ScalarType::Map),
            DataType::Struct { .. } => DataType::scalar(ScalarType::Struct),
            DataType::Enum { ty, .. } => (**ty).clone(),
            DataType::Validated { ty, .. } => match **ty {
                DataType::Numeric { .. } => NUMERIC,
                _ => (**ty).clone(),
            },
        }
    }

    /// The scalar family a type belongs to, through every wrapper.
    pub fn base_scalar(&self) -> ScalarType {
        match self {
            DataType::Scalar { ty } => *ty,
            DataType::Numeric { .. } => ScalarType::Numeric,
            DataType::Trait { ty, .. }
            | DataType::Enum { ty, .. }
            | DataType::Validated { ty, .. } => ty.base_scalar(),
            DataType::Array { .. } => ScalarType::Array,
            DataType::Map { .. } => ScalarType::Map,
            DataType::Struct { .. } => ScalarType::Struct,
        }
    }

    /// The type under a trait annotation, or the type itself.
    pub fn untraited(&self) -> &DataType {
        match self {
            DataType::Trait { ty, .. } => ty,
            other => other,
        }
    }

    pub fn traits(&self) -> &[String] {
        match self {
            DataType::Trait { traits, .. } => traits,
            _ => &[],
        }
    }

    /// The scalar a python `set` would hold this type as: a trait and a
    /// validated type hash as their base, an enum and a numeric(p,s) do not.
    fn set_scalar(&self) -> Option<ScalarType> {
        match self {
            DataType::Scalar { ty } => Some(*ty),
            DataType::Trait { ty, .. } => ty.set_scalar(),
            DataType::Validated { ty, .. } => match **ty {
                DataType::Scalar { ty } => Some(ty),
                _ => None,
            },
            _ => None,
        }
    }

    /// The scalar this type `==` in python, where no hash is consulted (a
    /// tuple membership test): an enum also equals its base there.
    fn eq_scalar(&self) -> Option<ScalarType> {
        match self {
            DataType::Enum { ty, .. } => ty.eq_scalar(),
            other => other.set_scalar(),
        }
    }

    pub fn eq_any(&self, scalars: &[ScalarType]) -> bool {
        self.eq_scalar().is_some_and(|x| scalars.contains(&x))
    }
}

/// python `left == right` between two types.
pub fn py_eq(left: &DataType, right: &DataType) -> bool {
    use DataType::*;
    match (left, right) {
        (Scalar { ty: a }, Scalar { ty: b }) => a == b,
        (Trait { ty: a, traits: ta }, Trait { ty: b, traits: tb }) => py_eq(a, b) && ta == tb,
        (Trait { ty, .. }, Scalar { .. }) => py_eq(ty, right),
        (Scalar { .. }, Trait { ty, .. }) => py_eq(ty, left),
        (Trait { ty: a, .. }, Enum { ty: b, .. } | Validated { ty: b, .. })
        | (Enum { ty: b, .. } | Validated { ty: b, .. }, Trait { ty: a, .. }) => py_eq(a, b),
        (Enum { ty: a, values: va }, Enum { ty: b, values: vb }) => py_eq(a, b) && va == vb,
        (Enum { ty, .. }, Scalar { .. }) => py_eq(ty, right),
        (Scalar { .. }, Enum { ty, .. }) => py_eq(ty, left),
        (Enum { ty: a, .. }, Validated { ty: b, .. })
        | (Validated { ty: b, .. }, Enum { ty: a, .. }) => py_eq(a, b),
        (Validated { ty, .. }, Scalar { .. }) => py_eq(ty, right),
        (Scalar { .. }, Validated { ty, .. }) => py_eq(ty, left),
        (
            Validated { ty: a, ranges: ra, pattern: pa },
            Validated { ty: b, ranges: rb, pattern: pb },
        ) => py_eq(a, b) && ra == rb && pa == pb,
        (Numeric { precision: a, scale: b }, Numeric { precision: c, scale: d }) => {
            a == c && b == d
        }
        (Array { value: a }, Array { value: b }) => py_eq(a, b),
        (Map { key: ka, value: va }, Map { key: kb, value: vb }) => py_eq(ka, kb) && py_eq(va, vb),
        (Struct { fields: a }, Struct { fields: b }) => {
            a.len() == b.len()
                && a.iter().zip(b).all(|(x, y)| x.name == y.name && py_eq(&x.ty, &y.ty))
        }
        _ => false,
    }
}

fn set_is(types: &[&DataType], scalars: &[ScalarType]) -> bool {
    let held: Vec<Option<ScalarType>> = types.iter().map(|x| x.set_scalar()).collect();
    held.iter().all(|x| x.is_some_and(|s| scalars.contains(&s)))
        && scalars.iter().all(|s| held.contains(&Some(*s)))
}

fn set_within(types: &[&DataType], scalars: &[ScalarType]) -> bool {
    types.iter().all(|x| x.set_scalar().is_some_and(|s| scalars.contains(&s)))
}

fn set_has(types: &[&DataType], scalar: ScalarType) -> bool {
    types.iter().any(|x| x.set_scalar() == Some(scalar))
}

fn prefer_trait(inputs: &[DataType], scalar: ScalarType) -> DataType {
    let target = DataType::scalar(scalar);
    inputs
        .iter()
        .find(|x| matches!(x, DataType::Trait { ty, .. } if py_eq(ty, &target)))
        .cloned()
        .unwrap_or(target)
}

/// The one type a set of inputs reads as, where a union casts its arms.
pub fn merge_datatypes(inputs: &[DataType]) -> DataType {
    use ScalarType::{Double, Float, Integer, Numeric};
    match inputs {
        [] => return UNKNOWN,
        [only] => return only.clone(),
        _ => {}
    }
    let bases: Vec<&DataType> = inputs.iter().map(|x| x.untraited()).collect();
    if set_is(&bases, &[Integer, Float]) {
        return prefer_trait(inputs, Float);
    }
    if set_has(&bases, Double) && set_within(&bases, &[Integer, Float, Double]) {
        return prefer_trait(inputs, Double);
    }
    if set_is(&bases, &[Integer, Numeric]) {
        return prefer_trait(inputs, Numeric);
    }
    let numeric_family = [Integer, Float, Double, Numeric];
    if inputs.iter().any(|x| x.is_numeric_type())
        && inputs
            .iter()
            .all(|x| x.is_numeric_type() || x.untraited().eq_any(&numeric_family))
    {
        if let Some(found) = inputs.iter().find(|x| x.is_numeric_type()) {
            return found.clone();
        }
    }
    inputs[0].clone()
}

/// The type an engine computes from the inputs (arithmetic, `coalesce`): a
/// decimal beside a float is a double there.
pub fn merge_computed_types(inputs: &[DataType]) -> DataType {
    use ScalarType::{Bigint, Double, Float, Integer, Numeric};
    let owned: Vec<DataType> = inputs.iter().map(|x| x.data_type()).collect();
    let bases: Vec<&DataType> = owned.iter().collect();
    if set_has(&bases, Numeric)
        && (set_has(&bases, Float) || set_has(&bases, Double))
        && set_within(&bases, &[Integer, Bigint, Float, Double, Numeric])
    {
        let winner = if set_has(&bases, Double) { Double } else { Float };
        return prefer_trait(inputs, winner);
    }
    merge_datatypes(inputs)
}

const NUMBER_FAMILY: [ScalarType; 6] = [
    ScalarType::Integer,
    ScalarType::Bigint,
    ScalarType::Float,
    ScalarType::Double,
    ScalarType::Numeric,
    ScalarType::Number,
];

pub fn is_compatible_datatype(left: &DataType, right: &DataType) -> bool {
    use DataType::{Enum, Trait, Validated};
    if let Trait { ty, .. } | Enum { ty, .. } | Validated { ty, .. } = left {
        return is_compatible_datatype(ty, right);
    }
    if let Trait { ty, .. } | Enum { ty, .. } | Validated { ty, .. } = right {
        return is_compatible_datatype(left, ty);
    }
    let is = |x: &DataType, s: ScalarType| *x == DataType::scalar(s);
    let either = |s: ScalarType| is(left, s) || is(right, s);
    if either(ScalarType::Any) || either(ScalarType::Null) {
        return true;
    }
    let numberlike = |x: &DataType| x.is_numeric_type() || x.eq_any(&NUMBER_FAMILY);
    if numberlike(left) && numberlike(right) {
        return true;
    }
    if left.is_numeric_type() || right.is_numeric_type() {
        return false;
    }
    either(ScalarType::Unknown) || py_eq(left, right)
}

/// Declared value domains dropped, the base type and its traits kept.
pub fn strip_value_domain(datatype: &DataType) -> DataType {
    match datatype {
        DataType::Trait { ty, traits } => DataType::Trait {
            ty: Box::new(strip_value_domain(ty)),
            traits: traits.clone(),
        },
        DataType::Validated { ty, .. } | DataType::Enum { ty, .. } => (**ty).clone(),
        other => other.clone(),
    }
}

/// The element type of a list, tuple or array literal, and whether it holds a
/// null. `Err` names the pair that cannot share a column.
pub fn reduce_element_datatypes(datatypes: &[DataType]) -> Result<(DataType, bool), String> {
    let nullable = datatypes.iter().any(|d| py_eq(d, &NULL));
    let mut non_null = datatypes.iter().filter(|d| !py_eq(d, &NULL));
    let Some(first) = non_null.next() else {
        return Ok((NULL, nullable));
    };
    let mut merged = first.clone();
    for next in non_null {
        if !is_compatible_datatype(&merged, next) {
            return Err(format!("Elements have incompatible types {merged} and {next}"));
        }
        merged = merge_datatypes(&[merged, next.clone()]);
    }
    Ok((merged, nullable))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(precision: u32, scale: u32) -> DataType {
        DataType::Numeric { precision, scale }
    }

    #[test]
    fn a_trait_equals_its_base_but_an_enum_does_not_hash_as_one() {
        let usd = DataType::with_traits(FLOAT, &["usd"]);
        assert!(py_eq(&usd, &FLOAT));
        let level = DataType::Enum { ty: Box::new(INTEGER), values: vec![Value::from(1)] };
        assert!(py_eq(&level, &INTEGER));
        assert!(level.eq_any(&[ScalarType::Integer]));
        assert_eq!(level.set_scalar(), None);
    }

    #[test]
    fn merging_prefers_the_trait_bearing_input() {
        let usd = DataType::with_traits(FLOAT, &["usd"]);
        assert_eq!(merge_datatypes(&[INTEGER, usd.clone()]), usd);
        assert_eq!(merge_datatypes(&[INTEGER, DOUBLE, FLOAT]), DOUBLE);
        assert_eq!(merge_datatypes(&[INTEGER, numeric(10, 2)]), numeric(10, 2));
        assert_eq!(merge_datatypes(&[STRING, INTEGER]), STRING);
    }

    #[test]
    fn a_decimal_beside_a_float_computes_as_the_float() {
        assert_eq!(merge_computed_types(&[numeric(10, 2), FLOAT]), FLOAT);
        assert_eq!(merge_computed_types(&[numeric(10, 2), DOUBLE, INTEGER]), DOUBLE);
        assert_eq!(merge_computed_types(&[numeric(10, 2), INTEGER]), numeric(10, 2));
    }

    #[test]
    fn the_number_family_is_mutually_compatible() {
        assert!(is_compatible_datatype(&numeric(10, 2), &INTEGER));
        assert!(is_compatible_datatype(&DataType::with_traits(INTEGER, &["year"]), &FLOAT));
        assert!(!is_compatible_datatype(&numeric(10, 2), &STRING));
        assert!(is_compatible_datatype(&STRING, &NULL));
        assert!(!is_compatible_datatype(&STRING, &DATE));
    }

    #[test]
    fn types_render_as_written() {
        let money = DataType::with_traits(numeric(15, 2), &["usd"]);
        assert_eq!(money.to_string(), "numeric(15,2)::usd");
        assert_eq!(DataType::array(INTEGER).to_string(), "list<int>");
        let ranged = DataType::Validated {
            ty: Box::new(INTEGER),
            ranges: vec![ValueRange { min: Value::from(0), max: Value::from(100) }],
            pattern: None,
        };
        assert_eq!(ranged.to_string(), "int[0..100]");
    }
}
