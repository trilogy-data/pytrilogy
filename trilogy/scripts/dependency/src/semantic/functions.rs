// The type and purpose a function call returns, read off its arguments. A
// port of `trilogy/core/functions/{registry,output_types,factory}.py`;
// operators are named by their python `FunctionType` value.

use super::types::*;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    #[serde(rename = "const")]
    Constant,
    Key,
    Property,
    UniqueProperty,
    Metric,
    Unknown,
}

impl Purpose {
    pub fn as_str(&self) -> &'static str {
        match self {
            Purpose::Constant => "const",
            Purpose::Key => "key",
            Purpose::Property => "property",
            Purpose::UniqueProperty => "unique_property",
            Purpose::Metric => "metric",
            Purpose::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Derivation {
    Root,
    Constant,
    Basic,
    Aggregate,
    Window,
    Filter,
    Rowset,
    Subselect,
    Multiselect,
    TvfUnion,
    Unnest,
    Union,
    Recursive,
    #[serde(rename = "group_to")]
    GroupTo,
}

impl Derivation {
    pub fn as_str(&self) -> &'static str {
        match self {
            Derivation::Root => "root",
            Derivation::Constant => "constant",
            Derivation::Basic => "basic",
            Derivation::Aggregate => "aggregate",
            Derivation::Window => "window",
            Derivation::Filter => "filter",
            Derivation::Rowset => "rowset",
            Derivation::Subselect => "subselect",
            Derivation::Multiselect => "multiselect",
            Derivation::TvfUnion => "tvf_union",
            Derivation::Unnest => "unnest",
            Derivation::Union => "union",
            Derivation::Recursive => "recursive",
            Derivation::GroupTo => "group_to",
        }
    }
}

/// A concept an expression reads, as it stood when read: what the purpose
/// and derivation of a concept built over it turn on.
#[derive(Debug, Clone, PartialEq)]
pub struct Parent {
    pub address: String,
    pub purpose: Purpose,
    pub constant: bool,
    /// An aggregate with no grain of its own: it makes its reader a metric.
    pub query_grained: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Null,
    /// A bool, number or string as written.
    Literal,
    /// A list, tuple or map of literals.
    Collection,
    DatePart,
    Concept(String),
    Function(&'static str),
    Aggregate { by: bool },
    NumberingWindow,
    NavigationWindow,
    Filter(Box<Val>),
    Subselect,
    Predicate,
    Paren(Box<Val>),
    /// An inline `(select ...)`: the address of its one output.
    Subquery(String),
    /// Something this resolver could not type.
    Unknown,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Val {
    pub ty: DataType,
    pub kind: Kind,
    pub purpose: Purpose,
    pub parents: Vec<Parent>,
    pub is_metric: bool,
    /// A string literal's value, a date part or an identifier.
    pub text: Option<String>,
    /// python truthiness of a literal: `coalesce` skips a falsy one.
    pub falsy: bool,
    /// Holds an aggregate written inline (not through a named concept).
    pub inline_aggregate: bool,
}

impl Val {
    pub fn new(ty: DataType, kind: Kind, purpose: Purpose) -> Self {
        Val {
            ty,
            kind,
            purpose,
            parents: Vec::new(),
            is_metric: false,
            text: None,
            falsy: false,
            inline_aggregate: false,
        }
    }

    pub fn unknown() -> Self {
        Val::new(UNKNOWN, Kind::Unknown, Purpose::Property)
    }

    pub fn literal(ty: DataType, text: &str, falsy: bool) -> Self {
        let mut out = Val::new(ty, Kind::Literal, Purpose::Constant);
        out.text = Some(text.to_string());
        out.falsy = falsy;
        out
    }

    pub fn is_literal(&self) -> bool {
        self.kind == Kind::Literal
    }

    pub fn is_string_literal(&self) -> bool {
        self.is_literal() && self.ty == STRING
    }

    pub fn is_null(&self) -> bool {
        self.kind == Kind::Null
    }

    pub fn is_unknown(&self) -> bool {
        self.kind == Kind::Unknown
    }

    /// The parents and metric flag of several values read together.
    pub fn inherit(mut self, args: &[Val]) -> Self {
        for arg in args {
            for parent in &arg.parents {
                if !self.parents.iter().any(|x| x.address == parent.address) {
                    self.parents.push(parent.clone());
                }
            }
            self.is_metric |= arg.is_metric;
            self.inline_aggregate |= arg.inline_aggregate;
        }
        self
    }
}

pub const AGGREGATES: [&str; 15] = [
    "max", "min", "sum", "avg", "stddev", "variance", "array_agg", "count", "count_distinct",
    "row_count", "any", "grouping", "grouping_id", "bool_or", "bool_and",
];
pub const ONE_TO_MANY: [&str; 2] = ["unnest", "date_spine"];
const DOMAIN_DROPPING: [&str; 7] =
    ["sum", "add", "subtract", "multiply", "divide", "power", "abs"];
const DATE_PARTS: [&str; 9] =
    ["year", "month", "day", "hour", "minute", "second", "week", "quarter", "day_of_week"];

/// Every operator this resolver types, so a name read from source (a trait's
/// `drop` list, an auto-derived `parent.suffix`) can be held as `&'static`.
const OPERATORS: &[&str] = &[
    "noop", "custom", "unnest", "recurse_edge", "union", "alias", "parenthetical", "case",
    "simple_case", "cast", "concat", "concat_strict", "concat_ws", "constant", "typed_constant",
    "coalesce", "greatest", "least", "isnull", "is_not_distinct", "nullif", "bool",
    "index_access", "map_access", "attr_access", "struct", "array", "array_distinct",
    "array_sum", "array_sort", "array_transform", "array_to_string", "array_filter",
    "array_reduce", "generate_array", "map_keys", "map_values", "split", "len", "divide",
    "multiply", "add", "subtract", "mod", "bit_and", "bit_or", "bit_xor", "bit_shift_left",
    "bit_shift_right", "round", "abs", "prior", "sqrt", "random", "floor", "ceil", "log",
    "power", "group", "grain_pin", "count", "count_distinct", "row_count", "sum", "max", "min",
    "avg", "stddev", "variance", "array_agg", "bool_or", "bool_and", "any", "grouping",
    "grouping_id", "lower", "upper", "substring", "strpos", "contains", "trim", "ltrim",
    "rtrim", "replace", "hash", "hex", "regexp_contains", "regexp_extract", "regexp_replace",
    "date", "datetime", "timestamp", "second", "minute", "hour", "day", "day_of_week", "week",
    "month", "quarter", "year", "month_name", "day_name", "format_time", "parse_time",
    "date_part", "date_truncate", "date_add", "date_sub", "date_diff", "date_spine",
    "geo_from_text", "geo_point", "geo_distance", "geo_contains", "geo_x", "geo_y",
    "geo_centroid", "geo_transform", "unix_to_timestamp", "current_date", "current_datetime",
    "current_timestamp", "row_tuple", "date_literal", "datetime_literal", "like", "ilike",
    "not_like", "not_ilike", "in", "not_in", "between", "is",
];

pub fn operator(name: &str) -> Option<&'static str> {
    OPERATORS.iter().copied().find(|x| *x == name)
}

pub fn is_aggregate(op: &str) -> bool {
    AGGREGATES.contains(&op)
}

/// The purpose the registry gives a call, before its arguments are weighed.
pub fn function_purpose(op: &str) -> Purpose {
    match op {
        "unnest" | "date_spine" | "union" => Purpose::Key,
        "current_date" | "current_datetime" | "current_timestamp" | "constant"
        | "typed_constant" => Purpose::Constant,
        "any" => Purpose::Property,
        _ if is_aggregate(op) => Purpose::Metric,
        _ => Purpose::Property,
    }
}

fn static_type(op: &str) -> Option<DataType> {
    let part = |ty: DataType, name: &str| DataType::with_traits(ty, &[name]);
    Some(match op {
        "date_spine" | "current_date" | "date" => DATE,
        "current_datetime" | "datetime" | "parse_time" => DATETIME,
        "current_timestamp" | "timestamp" | "unix_to_timestamp" => TIMESTAMP,
        "count" | "count_distinct" | "grouping" | "grouping_id" | "strpos" | "date_diff"
        | "floor" | "ceil" | "len" => INTEGER,
        "split" => DataType::array(STRING),
        "generate_array" => DataType::array(INTEGER),
        "array_to_string" | "replace" | "trim" | "ltrim" | "rtrim" | "substring" | "upper"
        | "lower" | "regexp_extract" | "regexp_replace" | "format_time" | "concat"
        | "concat_strict" | "concat_ws" | "hash" | "hex" => STRING,
        "bool" | "contains" | "regexp_contains" | "isnull" | "is_not_distinct" | "bool_and"
        | "bool_or" | "geo_contains" => BOOL,
        "second" | "minute" | "hour" | "day" | "week" | "month" | "quarter" | "year"
        | "day_of_week" => part(INTEGER, op),
        "day_name" | "month_name" => part(STRING, op),
        "power" | "sqrt" | "log" | "random" | "stddev" | "variance" => FLOAT,
        "geo_point" | "geo_from_text" | "geo_centroid" | "geo_transform" => GEOGRAPHY,
        "geo_distance" | "geo_x" | "geo_y" => NUMERIC,
        _ => return None,
    })
}

fn types(args: &[Val]) -> Vec<DataType> {
    args.iter().map(|x| x.ty.clone()).collect()
}

/// One representative per base family, a parameterized type preferred over
/// its bare keyword.
fn representative_types(types: &[DataType]) -> Vec<DataType> {
    let mut out: Vec<(ScalarType, DataType)> = Vec::new();
    for ty in types {
        let key = ty.untraited().base_scalar();
        match out.iter_mut().find(|(k, _)| *k == key) {
            Some((_, held)) => {
                let bare = |x: &DataType| matches!(x, DataType::Scalar { .. });
                if bare(held) && !bare(ty) {
                    *held = ty.clone();
                }
            }
            None => out.push((key, ty.clone())),
        }
    }
    out.into_iter().map(|(_, ty)| ty).collect()
}

fn pairwise_compatible(types: &[DataType]) -> bool {
    types
        .iter()
        .enumerate()
        .all(|(i, a)| types[i + 1..].iter().all(|b| is_compatible_datatype(a, b)))
}

fn coalesce_type(args: &[Val]) -> Result<DataType, String> {
    let kept: Vec<DataType> = args
        .iter()
        .filter(|x| !x.is_null() && !x.falsy)
        .map(|x| x.ty.clone())
        .collect();
    if kept.is_empty() {
        return Ok(UNKNOWN);
    }
    let reps = representative_types(&kept);
    if reps.len() == 1 {
        return Ok(reps[0].clone());
    }
    if !pairwise_compatible(&reps) {
        return Err("All arguments to coalesce must be of compatible types".to_string());
    }
    Ok(merge_computed_types(&reps))
}

/// The type of a CASE, from the value each branch returns.
pub fn case_type(branches: &[Val]) -> Result<DataType, String> {
    let fail = || "All case expressions must have the same output datatype".to_string();
    let mut constant = Vec::new();
    let mut non_constant = Vec::new();
    for branch in branches {
        if py_eq(&branch.ty, &NULL) || py_eq(&branch.ty.data_type(), &UNKNOWN) {
            continue;
        }
        let side = if branch.is_literal() { &mut constant } else { &mut non_constant };
        side.push(branch.ty.clone());
    }
    let reps = representative_types(&non_constant);
    if reps.len() > 1 {
        return Err(fail());
    }
    if let Some(target) = reps.first() {
        if constant.iter().any(|c| !is_compatible_datatype(target, c)) {
            return Err(fail());
        }
        if constant.is_empty() {
            return Ok(target.clone());
        }
        let mut all = vec![target.clone()];
        all.extend(constant);
        return Ok(merge_datatypes(&all));
    }
    let reps = representative_types(&constant);
    match reps.len() {
        0 => Ok(UNKNOWN),
        1 => Ok(reps[0].clone()),
        _ if pairwise_compatible(&reps) => Ok(merge_datatypes(&reps)),
        _ => Err(fail()),
    }
}

fn decimal_digits(ty: &DataType) -> Option<(u32, u32)> {
    match ty {
        DataType::Numeric { precision, scale } => Some((*precision, *scale)),
        DataType::Scalar { ty: ScalarType::Integer } => Some((10, 0)),
        DataType::Scalar { ty: ScalarType::Bigint } => Some((19, 0)),
        _ => None,
    }
}

fn multiply_type(args: &[Val]) -> DataType {
    let all = types(args);
    let digits: Vec<Option<(u32, u32)>> =
        all.iter().map(|x| decimal_digits(x.untraited())).collect();
    let decimal = all.iter().any(|x| x.untraited().is_numeric_type());
    if !decimal || digits.iter().any(|x| x.is_none()) {
        return merge_computed_types(&all);
    }
    let sum = |pick: fn(&(u32, u32)) -> u32| -> u32 {
        digits.iter().flatten().map(pick).sum::<u32>().min(38)
    };
    DataType::Numeric { precision: sum(|x| x.0), scale: sum(|x| x.1) }
}

fn divide_type(args: &[Val]) -> DataType {
    let all = types(args);
    let whole =
        |x: &DataType| x.untraited().eq_any(&[ScalarType::Integer, ScalarType::Bigint]);
    if all.iter().all(whole) {
        return DOUBLE;
    }
    let merged = merge_computed_types(&all);
    if py_eq(&merged.data_type(), &NUMERIC) {
        return DOUBLE;
    }
    merged
}

/// A cast's type: the target, carrying the source's traits.
pub fn cast_type(source: &DataType, target: &DataType) -> DataType {
    let mut traits: Vec<String> = source.traits().to_vec();
    match target {
        DataType::Trait { ty, traits: added } => {
            for name in added {
                if !traits.contains(name) {
                    traits.push(name.clone());
                }
            }
            DataType::Trait { ty: ty.clone(), traits }
        }
        _ if !traits.is_empty() => DataType::Trait { ty: Box::new(target.clone()), traits },
        _ => target.clone(),
    }
}

fn date_part_arg(args: &[Val], index: usize) -> Result<&str, String> {
    args.get(index)
        .and_then(|x| x.text.as_deref())
        .filter(|x| DATE_PARTS.contains(x))
        .ok_or_else(|| "expected a date part".to_string())
}

fn date_trunc_type(args: &[Val]) -> Result<DataType, String> {
    match date_part_arg(args, 1)? {
        "year" | "month" | "day" | "week" | "quarter" => Ok(DATE),
        "hour" | "minute" | "second" => {
            Ok(if py_eq(&args[0].ty, &TIMESTAMP) { TIMESTAMP } else { DATETIME })
        }
        other => Err(format!("Date truncation not supported for {other}")),
    }
}

fn date_offset_type(args: &[Val]) -> Result<DataType, String> {
    let part = date_part_arg(args, 1)?;
    let base = args[0].ty.data_type();
    if base.eq_any(&[ScalarType::Datetime, ScalarType::Timestamp]) {
        return Ok(base);
    }
    Ok(if matches!(part, "hour" | "minute" | "second") { DATETIME } else { DATE })
}

fn element_type(ty: &DataType) -> DataType {
    match ty {
        DataType::Array { value } | DataType::Map { value, .. } => (**value).clone(),
        other => other.clone(),
    }
}

fn first(args: &[Val]) -> Result<DataType, String> {
    args.first().map(|x| x.ty.clone()).ok_or_else(|| "missing argument".to_string())
}

fn derived_type(op: &str, args: &[Val]) -> Result<DataType, String> {
    let at = |i: usize| {
        args.get(i).map(|x| x.ty.clone()).ok_or_else(|| format!("{op} missing argument {i}"))
    };
    Ok(match op {
        "unnest" => match first(args)? {
            DataType::Array { value } | DataType::Map { value, .. } => *value,
            _ => STRING,
        },
        "group" | "grain_pin" | "array_distinct" | "array_sort" | "nullif" | "prior"
        | "bit_and" | "bit_or" | "bit_xor" | "bit_shift_left" | "bit_shift_right" | "round" => {
            first(args)?
        }
        "index_access" | "map_access" | "array_sum" => element_type(&first(args)?),
        "map_keys" | "map_values" => DataType::array(match first(args)? {
            DataType::Map { key, .. } if op == "map_keys" => *key,
            DataType::Map { value, .. } => *value,
            _ => STRING,
        }),
        "array_transform" | "array_filter" => DataType::array(at(2)?),
        "array_reduce" => at(4)?,
        "attr_access" => match first(args)? {
            DataType::Struct { fields } => {
                let name = args.get(1).and_then(|x| x.text.clone()).unwrap_or_default();
                fields
                    .into_iter()
                    .find(|x| x.name == name)
                    .map(|x| x.ty)
                    .ok_or_else(|| format!("struct has no field {name}"))?
            }
            other => other,
        },
        "coalesce" | "greatest" | "least" => coalesce_type(args)?,
        "date_truncate" => date_trunc_type(args)?,
        "date_part" => DataType::with_traits(INTEGER, &[date_part_arg(args, 1)?]),
        "date_add" | "date_sub" => date_offset_type(args)?,
        "add" | "subtract" | "mod" => merge_computed_types(&types(args)),
        "multiply" => multiply_type(args),
        "divide" => divide_type(args),
        "cast" | "typed_constant" => cast_type(&at(0)?, &at(1)?),
        "array" => DataType::array(reduce_element_datatypes(&types(args))?.0),
        "array_agg" => DataType::array(merge_datatypes(&types(args))),
        "avg" => {
            let base = first(args)?;
            if base.untraited().eq_any(&[ScalarType::Integer, ScalarType::Bigint]) {
                DOUBLE
            } else {
                base
            }
        }
        _ => match static_type(op) {
            Some(ty) => ty,
            None => merge_datatypes(&types(args)),
        },
    })
}

/// A declared type: the bases it annotates and the operators that shed it.
#[derive(Debug, Clone, PartialEq)]
pub struct CustomType {
    pub name: String,
    pub bases: Vec<DataType>,
    pub drop_on: Vec<String>,
}

pub trait TypeLookup {
    fn custom_type(&self, name: &str) -> Option<&CustomType>;
}

fn refine(op: &str, ty: DataType, lookup: &dyn TypeLookup) -> DataType {
    let ty = if DOMAIN_DROPPING.contains(&op) { strip_value_domain(&ty) } else { ty };
    let DataType::Trait { ty: inner, traits } = &ty else {
        return ty;
    };
    let kept: Vec<String> = traits
        .iter()
        .filter(|t| {
            !lookup
                .custom_type(t)
                .is_some_and(|declared| declared.drop_on.iter().any(|d| d == op))
        })
        .cloned()
        .collect();
    if kept.len() == traits.len() {
        return ty;
    }
    DataType::Trait { ty: inner.clone(), traits: kept }
}

impl TypeLookup for std::collections::HashMap<String, CustomType> {
    fn custom_type(&self, name: &str) -> Option<&CustomType> {
        self.get(name)
    }
}

/// The type `op` returns over `args`: the one rule python's function
/// factory and this crate's resolver both type a call by. A case is given
/// the value of each branch.
pub fn output_type(op: &str, args: &[Val], lookup: &dyn TypeLookup) -> Result<DataType, String> {
    let op = operator(op).ok_or_else(|| format!("Function {op} has no typing rule"))?;
    let ty = match op {
        "case" | "simple_case" => case_type(args)?,
        _ => derived_type(op, args)?,
    };
    Ok(refine(op, ty, lookup))
}

/// `date(s)`, `datetime(s)` and `timestamp(s)` of a string are its cast.
fn read_target(op: &str, args: &[Val]) -> Option<DataType> {
    let target = match op {
        "date" => DATE,
        "datetime" => DATETIME,
        "timestamp" => TIMESTAMP,
        _ => return None,
    };
    match args {
        [only] if py_eq(&only.ty.data_type(), &STRING) => Some(target),
        _ => None,
    }
}

/// `op` applied to `args`: the value python's `create_function` builds.
pub fn call(op: &'static str, args: &[Val], lookup: &dyn TypeLookup) -> Result<Val, String> {
    if let Some(target) = read_target(op, args) {
        if args[0].is_string_literal() {
            return Ok(Val::new(target, Kind::Function("constant"), Purpose::Constant));
        }
        return call("cast", &[args[0].clone(), type_arg(target)], lookup);
    }
    if let ("cast", [source, target]) = (op, args) {
        let instant = target.ty.eq_any(&[ScalarType::Date, ScalarType::Datetime, ScalarType::Timestamp]);
        if source.is_string_literal() && instant {
            return Ok(Val::new(target.ty.clone(), Kind::Function("constant"), Purpose::Constant));
        }
    }
    let fixed = matches!(op, "cast" | "typed_constant") || static_type(op).is_some();
    if args.iter().any(|x| x.is_unknown()) && !fixed {
        return Ok(Val::unknown().inherit(args));
    }
    let ty = refine(op, derived_type(op, args)?, lookup);
    let mut out = Val::new(ty, Kind::Function(op), function_purpose(op)).inherit(args);
    if is_aggregate(op) {
        out.inline_aggregate = true;
    }
    Ok(out)
}

/// A datatype in an argument position (`cast(x as int)`).
pub fn type_arg(ty: DataType) -> Val {
    Val::new(ty, Kind::Literal, Purpose::Constant)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoTypes;
    impl TypeLookup for NoTypes {
        fn custom_type(&self, _name: &str) -> Option<&CustomType> {
            None
        }
    }

    fn value(ty: DataType) -> Val {
        Val::new(ty, Kind::Concept("local.x".to_string()), Purpose::Property)
    }

    fn typed(op: &'static str, args: &[Val]) -> DataType {
        call(op, args, &NoTypes).unwrap().ty
    }

    #[test]
    fn integer_division_is_a_double() {
        assert_eq!(typed("divide", &[value(INTEGER), value(INTEGER)]), DOUBLE);
        let ranged = DataType::Validated { ty: Box::new(INTEGER), ranges: vec![], pattern: None };
        assert_eq!(typed("divide", &[value(ranged), value(INTEGER)]), DOUBLE);
        let money = DataType::Numeric { precision: 15, scale: 2 };
        assert_eq!(typed("divide", &[value(money.clone()), value(INTEGER)]), DOUBLE);
        let usd = DataType::with_traits(money, &["usd"]);
        assert_eq!(typed("divide", &[value(usd.clone()), value(INTEGER)]), usd);
    }

    #[test]
    fn a_decimal_product_sums_its_digits() {
        let a = DataType::Numeric { precision: 15, scale: 2 };
        assert_eq!(
            typed("multiply", &[value(a.clone()), value(a)]),
            DataType::Numeric { precision: 30, scale: 4 }
        );
    }

    #[test]
    fn a_date_part_is_a_trait_on_an_integer() {
        assert_eq!(typed("year", &[value(DATE)]), DataType::with_traits(INTEGER, &["year"]));
        let mut part = Val::new(DataType::scalar(ScalarType::DatePart), Kind::DatePart, Purpose::Constant);
        part.text = Some("hour".to_string());
        assert_eq!(typed("date_truncate", &[value(TIMESTAMP), part.clone()]), TIMESTAMP);
        assert_eq!(typed("date_add", &[value(DATE), part, value(INTEGER)]), DATETIME);
    }

    #[test]
    fn coalesce_skips_a_falsy_literal() {
        let zero = Val::literal(INTEGER, "0", true);
        let money = DataType::Numeric { precision: 15, scale: 2 };
        assert_eq!(typed("coalesce", &[value(money.clone()), zero]), money);
    }

    #[test]
    fn a_case_widens_a_literal_into_its_column() {
        let money = DataType::Numeric { precision: 15, scale: 2 };
        let zero = Val::literal(FLOAT, "0.0", true);
        assert_eq!(case_type(&[value(money.clone()), zero]).unwrap(), money);
        assert!(case_type(&[value(STRING), value(INTEGER)]).is_err());
    }

    #[test]
    fn a_string_read_as_a_date_is_a_constant() {
        let out = call("date", &[Val::literal(STRING, "2024-01-01", false)], &NoTypes).unwrap();
        assert_eq!((out.ty, out.purpose), (DATE, Purpose::Constant));
    }
}
