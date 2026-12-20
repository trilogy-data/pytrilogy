// Expression typing over the parse tree: a port of the expression half of
// `trilogy/parsing/v2/rules`. Each rule returns a `Val`, the type and shape of
// what python would have built.

use super::functions::*;
use super::resolver::{children, string_value, Resolver};
use super::types::*;
use crate::trilogy_parser::{Rule, TrilogyParser};
use pest::iterators::Pair;
use pest::Parser;
use serde_json::Value;
use std::collections::HashMap;

const BOOLEAN_OPERATORS: [&str; 7] =
    ["like", "ilike", "not_like", "not_ilike", "in", "between", "is"];

fn boolean(args: &[Val]) -> Val {
    Val::new(BOOL, Kind::Predicate, Purpose::Property).inherit(args)
}

fn int_literal(text: &str) -> Val {
    Val::literal(INTEGER, text, text.trim_start_matches('-').parse::<i64>() == Ok(0))
}

fn float_literal(text: &str) -> Val {
    Val::literal(FLOAT, text, text.parse::<f64>() == Ok(0.0))
}

fn date_part(text: &str) -> Val {
    let mut out =
        Val::new(DataType::scalar(ScalarType::DatePart), Kind::DatePart, Purpose::Constant);
    out.text = Some(text.to_ascii_lowercase());
    out
}

fn rule_name(rule: Rule) -> String {
    format!("{rule:?}")
}

/// The operator a function rule calls: `fcoalesce` is `coalesce`.
fn rule_operator(rule: Rule) -> Option<&'static str> {
    let name = rule_name(rule);
    match name.as_str() {
        "fdate_trunc" => Some("date_truncate"),
        "fsub" => Some("subtract"),
        "fmul" => Some("multiply"),
        "fdiv" => Some("divide"),
        "fgrain" => Some("grain_pin"),
        "fdistinct" | "fgroup" => Some("group"),
        "fcurrent_date" => Some("current_date"),
        "fcurrent_datetime" => Some("current_datetime"),
        "fcurrent_timestamp" => Some("current_timestamp"),
        _ => operator(&name).or_else(|| operator(name.strip_prefix('f')?)),
    }
}

fn json_literal(pair: &Pair<Rule>) -> Value {
    let text = pair.as_str().trim();
    match pair.as_rule() {
        Rule::string_lit => Value::String(string_value(pair)),
        Rule::signed_int_lit | Rule::int_lit => {
            text.replace(' ', "").parse::<i64>().map(Value::from).unwrap_or(Value::Null)
        }
        _ => text.replace(' ', "").parse::<f64>().map(Value::from).unwrap_or(Value::Null),
    }
}

fn range(spec: &Pair<Rule>) -> ValueRange {
    let mut bounds = [Value::Null, Value::Null];
    let mut side = 0;
    let mut ranged = false;
    for part in spec.clone().into_inner() {
        if part.as_rule() == Rule::RANGE_SEP {
            side = 1;
            ranged = true;
        } else {
            bounds[side] = json_literal(&part);
        }
    }
    let [min, max] = bounds;
    if ranged {
        ValueRange { min, max }
    } else {
        ValueRange { min: min.clone(), max: min }
    }
}

/// Held to `ROW_NUMBER_REMOVED` in `trilogy/parsing/v2/rules/token_rules.py`.
const ROW_NUMBER_REMOVED: &str = "row_number is not supported: a numbering window ranks the distinct tuples of its fields, not the rows, so it repeats a number wherever a tuple repeats. Use rank or dense_rank.";

impl<'i, 's, 'a> Resolver<'i, 's, 'a> {
    fn fail(&mut self, pair: &Pair<Rule>, message: String, args: &[Val]) -> Val {
        self.diagnose(pair, message);
        Val::unknown().inherit(args)
    }

    fn apply(&mut self, pair: &Pair<Rule>, op: &'static str, args: &[Val]) -> Val {
        if BOOLEAN_OPERATORS.contains(&op) {
            return boolean(args);
        }
        match call(op, args, &self.out) {
            Ok(mut value) => {
                value.is_metric |= function_purpose(op) == Purpose::Metric;
                value
            }
            Err(message) => self.fail(pair, message, args),
        }
    }

    // ---- datatypes --------------------------------------------------------

    /// A trait applied to `base`: a trait declared with a validator narrows
    /// the base to it.
    fn with_trait(&mut self, pair: &Pair<Rule>, base: DataType, name: &str) -> DataType {
        let Some(declared) = self.out.custom_type(name) else {
            self.diagnose(pair, format!("Invalid type (trait) {name} for {base}"));
            return DataType::Trait { ty: Box::new(base), traits: vec![name.to_string()] };
        };
        let validator = declared.bases.iter().find_map(|x| match x {
            DataType::Validated { ranges, pattern, .. } => Some((ranges.clone(), pattern.clone())),
            _ => None,
        });
        let ty = match (validator, &base) {
            (Some(_), DataType::Enum { .. }) | (None, _) => base,
            (Some((ranges, pattern)), DataType::Validated { ty, .. }) => {
                DataType::Validated { ty: ty.clone(), ranges, pattern }
            }
            (Some((ranges, pattern)), _) => {
                DataType::Validated { ty: Box::new(base), ranges, pattern }
            }
        };
        DataType::Trait { ty: Box::new(ty), traits: vec![name.to_string()] }
    }

    /// A type position that names something instead of spelling a type: a
    /// declared type, or a concept whose type is meant.
    fn named_type(&mut self, pair: &Pair<Rule>) -> DataType {
        let name = pair.as_str();
        if let Some(declared) = self.out.custom_type(name) {
            let base = declared.bases.first().cloned().unwrap_or(UNKNOWN);
            return self.with_trait(pair, base.untraited_validated(), name);
        }
        match self.lookup(name) {
            Some(concept) => concept.datatype,
            None => {
                self.diagnose(pair, format!("Unknown type {name}"));
                UNKNOWN
            }
        }
    }

    fn type_or_name(&mut self, pair: &Pair<Rule>) -> DataType {
        match pair.as_rule() {
            Rule::IDENTIFIER => self.named_type(pair),
            _ => self.data_type(pair),
        }
    }

    fn struct_type(&mut self, pair: &Pair<Rule>) -> DataType {
        let mut fields = Vec::new();
        for part in pair.clone().into_inner() {
            if part.as_rule() == Rule::IDENTIFIER {
                let name = part.as_str().rsplit('.').next().unwrap_or_default().to_string();
                let ty = self.lookup(part.as_str()).map(|x| x.datatype).unwrap_or(UNKNOWN);
                fields.push(StructField { name, ty });
                continue;
            }
            let inner = children(&part);
            let (Some(name), Some(ty)) = (inner.first(), inner.get(1)) else { continue };
            let ty = self.data_type(ty);
            fields.push(StructField { name: name.as_str().to_string(), ty });
        }
        DataType::Struct { fields }
    }

    fn validated_type(&mut self, pair: &Pair<Rule>) -> DataType {
        let mut base = UNKNOWN;
        let mut ranges = Vec::new();
        let mut traits = Vec::new();
        for part in pair.clone().into_inner() {
            match part.as_rule() {
                Rule::numeric_type => base = self.data_type_inner(&part),
                Rule::VALIDATED_TYPE_BASE => {
                    base = ScalarType::parse(part.as_str()).map(DataType::scalar).unwrap_or(UNKNOWN)
                }
                Rule::range_spec => ranges.push(range(&part)),
                Rule::IDENTIFIER => traits.push(part),
                _ => {}
            }
        }
        let mut out = match (py_eq(&base, &STRING), ranges.first()) {
            (true, Some(ValueRange { min: Value::String(pattern), .. })) => DataType::Validated {
                ty: Box::new(base),
                ranges: Vec::new(),
                pattern: Some(pattern.clone()),
            },
            _ => DataType::Validated { ty: Box::new(base), ranges, pattern: None },
        };
        for name in traits {
            out = self.with_trait(&name, out, name.as_str());
        }
        out
    }

    fn data_type_inner(&mut self, pair: &Pair<Rule>) -> DataType {
        let parts = children(pair);
        match pair.as_rule() {
            Rule::numeric_type => {
                let digit = |i: usize| {
                    parts.get(i).and_then(|x| x.as_str().trim().parse::<u32>().ok()).unwrap_or(0)
                };
                DataType::Numeric { precision: digit(0), scale: digit(1) }
            }
            Rule::list_type => match parts.first() {
                Some(value) => DataType::array(self.type_or_name(value)),
                None => UNKNOWN,
            },
            Rule::map_type => match (parts.first(), parts.get(1)) {
                (Some(key), Some(value)) => DataType::Map {
                    key: Box::new(self.type_or_name(key)),
                    value: Box::new(self.type_or_name(value)),
                },
                _ => UNKNOWN,
            },
            Rule::struct_type => self.struct_type(pair),
            Rule::enum_type => {
                let Some(base) = parts.first() else { return UNKNOWN };
                DataType::Enum {
                    ty: Box::new(self.data_type(base)),
                    values: parts[1..].iter().map(json_literal).collect(),
                }
            }
            _ => ScalarType::parse(pair.as_str()).map(DataType::scalar).unwrap_or(UNKNOWN),
        }
    }

    /// A `data_type` or `validated_type` node.
    pub(crate) fn data_type(&mut self, pair: &Pair<Rule>) -> DataType {
        if pair.as_rule() == Rule::validated_type {
            return self.validated_type(pair);
        }
        let parts = children(pair);
        let Some(first) = parts.first() else { return UNKNOWN };
        let mut out = self.data_type_inner(first);
        for name in parts[1..].iter().filter(|x| x.as_rule() == Rule::IDENTIFIER) {
            out = self.with_trait(name, out, name.as_str());
        }
        out
    }

    // ---- names ------------------------------------------------------------

    fn bound(&self, name: &str) -> Option<Val> {
        self.scopes.last()?.get(name).cloned()
    }

    fn concept_ref(&mut self, pair: &Pair<Rule>) -> Val {
        let name = pair.as_str();
        if let Some(value) = self.bound(name) {
            return value;
        }
        let scoped = match self.call_namespace.last() {
            Some(Some(namespace)) => self.lookup(&format!("{namespace}.{name}")),
            _ => None,
        };
        if let Some(concept) = scoped.or_else(|| self.lookup(name)) {
            return self.concept_value(&concept);
        }
        if let Some(value) = self.struct_field(pair, name) {
            return value;
        }
        self.fail(pair, format!("Undefined concept: {name}"), &[])
    }

    /// `owner.field`, where `owner` is a struct concept.
    fn struct_field(&mut self, pair: &Pair<Rule>, name: &str) -> Option<Val> {
        let (owner, field) = name.rsplit_once('.')?;
        let owner = match self.bound(owner) {
            Some(value) => value,
            None => {
                let concept = self.lookup(owner)?;
                self.concept_value(&concept)
            }
        };
        if !matches!(owner.ty.untraited(), DataType::Struct { .. }) {
            return None;
        }
        let key = Val::literal(STRING, field, false);
        Some(self.apply(pair, "attr_access", &[owner, key]))
    }

    fn custom_call(&mut self, pair: &Pair<Rule>, name: &str, args: Vec<Val>) -> Val {
        let Some(function) = self.out.functions.get(name).cloned() else {
            return self.fail(pair, format!("Undefined function: @{name}"), &args);
        };
        if self.scopes.len() > 32 {
            return self.fail(pair, format!("Function @{name} recurses too deeply"), &args);
        }
        let mut scope = HashMap::new();
        for (index, (param, default)) in function.params.iter().enumerate() {
            let value = match (args.get(index), default) {
                (Some(arg), _) => arg.clone(),
                (None, Some(text)) => self.eval_text(pair, text, Rule::expr),
                (None, None) => Val::unknown(),
            };
            scope.insert(param.clone(), value);
        }
        self.scopes.push(scope);
        self.call_namespace.push(function.namespace.clone());
        let out = self.eval_text(pair, &function.body, Rule::conditional);
        self.call_namespace.pop();
        self.scopes.pop();
        out
    }

    fn eval_text(&mut self, at: &Pair<Rule>, text: &str, rule: Rule) -> Val {
        match TrilogyParser::parse(rule, text) {
            Ok(mut pairs) => match pairs.next() {
                Some(body) => self.eval(&body),
                None => Val::unknown(),
            },
            Err(_) => self.fail(at, "Unable to parse function body".to_string(), &[]),
        }
    }

    /// `@f` applied to one element of an array.
    fn lambda(&mut self, pair: &Pair<Rule>, element: DataType) -> Val {
        let name = children(pair).first().map(|x| x.as_str().to_string()).unwrap_or_default();
        let arg = Val::new(element, Kind::Function("alias"), Purpose::Property);
        self.custom_call(pair, &name, vec![arg])
    }

    // ---- literals ---------------------------------------------------------

    fn collection(&mut self, pair: &Pair<Rule>, items: &[Val]) -> Val {
        let types: Vec<DataType> = items.iter().map(|x| x.ty.clone()).collect();
        let element = match reduce_element_datatypes(&types) {
            Ok((ty, _)) => ty,
            Err(message) => {
                self.diagnose(pair, message);
                UNKNOWN
            }
        };
        let constant = items.iter().all(|x| x.parents.is_empty() && !x.is_unknown());
        let kind = if constant { Kind::Collection } else { Kind::Function("array") };
        Val::new(DataType::array(element), kind, Purpose::Constant).inherit(items)
    }

    fn map_literal(&mut self, pair: &Pair<Rule>) -> Val {
        let items = self.eval_all(pair);
        let pick = |offset: usize| -> Vec<DataType> {
            items.iter().skip(offset).step_by(2).map(|x| x.ty.clone()).collect()
        };
        let reduce = |types: Vec<DataType>| {
            reduce_element_datatypes(&types).map(|x| x.0).unwrap_or(UNKNOWN)
        };
        let ty = DataType::Map { key: Box::new(reduce(pick(0))), value: Box::new(reduce(pick(1))) };
        Val::new(ty, Kind::Collection, Purpose::Constant)
    }

    fn struct_literal(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let mut fields = Vec::new();
        let mut values = Vec::new();
        for item in parts.chunks(2) {
            let [value, name] = item else { continue };
            let value = self.eval(value);
            fields.push(StructField { name: name.as_str().to_string(), ty: value.ty.clone() });
            values.push(value);
        }
        Val::new(DataType::Struct { fields }, Kind::Function("struct"), Purpose::Property)
            .inherit(&values)
    }

    fn literal(&mut self, pair: &Pair<Rule>) -> Val {
        let text = pair.as_str().trim();
        match pair.as_rule() {
            Rule::null_lit => Val::new(NULL, Kind::Null, Purpose::Constant),
            Rule::string_lit => {
                let value = string_value(pair);
                Val::literal(STRING, &value, value.is_empty())
            }
            Rule::bool_lit => Val::literal(BOOL, text, text.eq_ignore_ascii_case("false")),
            Rule::float_lit | Rule::signed_float_lit => float_literal(&text.replace(' ', "")),
            Rule::int_lit | Rule::signed_int_lit => int_literal(&text.replace(' ', "")),
            Rule::neg_literal => match children(pair).last() {
                Some(inner) => self.literal(inner),
                None => Val::unknown(),
            },
            Rule::array_lit | Rule::tuple_lit => {
                let items = self.eval_all(pair);
                self.collection(pair, &items)
            }
            Rule::map_lit => self.map_literal(pair),
            Rule::struct_lit => self.struct_literal(pair),
            _ => match children(pair).first() {
                Some(inner) => self.literal(inner),
                None => Val::unknown(),
            },
        }
    }

    // ---- operators --------------------------------------------------------

    fn eval_all(&mut self, pair: &Pair<Rule>) -> Vec<Val> {
        children(pair).iter().map(|x| self.eval(x)).collect()
    }

    fn logical(&mut self, pair: &Pair<Rule>) -> Val {
        let operands: Vec<Pair<Rule>> = children(pair)
            .into_iter()
            .filter(|x| !matches!(x.as_rule(), Rule::LOGICAL_AND | Rule::LOGICAL_OR))
            .collect();
        match operands.as_slice() {
            [only] => self.eval(only),
            many => {
                let values: Vec<Val> = many.iter().map(|x| self.eval(x)).collect();
                boolean(&values)
            }
        }
    }

    fn comparison(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        if let [only] = parts.as_slice() {
            return self.eval(only);
        }
        let values: Vec<Val> = parts
            .iter()
            .filter(|x| x.as_rule() != Rule::COMPARISON_OPERATOR)
            .map(|x| self.eval(x))
            .collect();
        boolean(&values)
    }

    fn binary_operator(text: &str) -> &'static str {
        let folded = text.to_ascii_lowercase();
        match folded.split_ascii_whitespace().collect::<Vec<_>>().join(" ").as_str() {
            "+" => "add",
            "-" => "subtract",
            "||" => "concat_strict",
            "*" => "multiply",
            "/" => "divide",
            "%" => "mod",
            _ => "like",
        }
    }

    fn binary_chain(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let Some(first) = parts.first() else { return Val::unknown() };
        let mut out = self.eval(first);
        for step in parts[1..].chunks(2) {
            let [op, right] = step else { continue };
            let right = self.eval(right);
            out = self.apply(pair, Self::binary_operator(op.as_str()), &[out, right]);
        }
        out
    }

    fn negate(&mut self, pair: &Pair<Rule>, value: Val) -> Val {
        if value.is_literal() && value.ty.eq_any(&[ScalarType::Integer, ScalarType::Float]) {
            return value;
        }
        let minus = int_literal("-1");
        self.apply(pair, "multiply", &[value, minus])
    }

    fn power(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let negations = parts.iter().filter(|x| x.as_rule() == Rule::UNARY_MINUS).count();
        let mut operands = parts
            .iter()
            .filter(|x| !matches!(x.as_rule(), Rule::UNARY_MINUS | Rule::POWER_OPERATOR));
        let Some(base) = operands.next() else { return Val::unknown() };
        let mut out = self.eval(base);
        if let Some(exponent) = operands.next() {
            let exponent = self.eval(exponent);
            out = self.apply(pair, "power", &[out, exponent]);
        }
        for _ in 0..negations {
            out = self.negate(pair, out);
        }
        out
    }

    fn cast(&mut self, pair: &Pair<Rule>, source: Val, target: &Pair<Rule>) -> Val {
        let target = match target.as_rule() {
            Rule::IDENTIFIER => {
                let base = source.ty.untraited().clone();
                self.with_trait(target, base, target.as_str())
            }
            _ => self.data_type(target),
        };
        self.apply(pair, "cast", &[source, type_arg(target)])
    }

    fn access_tail(&mut self, tail: &Pair<Rule>, value: Val) -> Val {
        let Some(inner) = children(tail).into_iter().next() else { return value };
        match tail.as_rule() {
            Rule::dcolon_tail => self.cast(tail, value, &inner),
            Rule::dot_tail => {
                let name = match inner.as_rule() {
                    Rule::string_lit => string_value(&inner),
                    _ => inner.as_str().to_string(),
                };
                let key = Val::literal(STRING, &name, false);
                self.apply(tail, "attr_access", &[value, key])
            }
            _ => {
                let key = self.literal(&inner);
                let keyed = matches!(value.ty.untraited(), DataType::Map { .. });
                let op = if keyed { "map_access" } else { "index_access" };
                self.apply(tail, op, &[value, key])
            }
        }
    }

    fn filter(content: Val, condition: Val) -> Val {
        let mut out = Val::new(
            content.ty.clone(),
            Kind::Filter(Box::new(content.clone())),
            Purpose::Property,
        );
        out = out.inherit(&[content, condition]);
        out.is_metric = false;
        out
    }

    fn access_chain(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let Some(head) = parts.first() else { return Val::unknown() };
        let mut out = self.eval(head);
        for tail in &parts[1..] {
            out = match tail.as_rule() {
                Rule::conditional => {
                    let condition = self.eval(tail);
                    let content = match out.kind {
                        Kind::Paren(inner) => *inner,
                        _ => out,
                    };
                    Self::filter(content, condition)
                }
                _ => self.access_tail(tail, out),
            };
        }
        out
    }

    fn paren_group(&mut self, pair: &Pair<Rule>) -> Val {
        let items = self.eval_all(pair);
        let body = pair.as_str().trim_end_matches(')').trim_end();
        match items.as_slice() {
            [only] if !body.ends_with(',') => {
                let mut out = only.clone();
                out.kind = Kind::Paren(Box::new(only.clone()));
                out
            }
            _ => self.collection(pair, &items),
        }
    }

    // ---- aggregates and windows --------------------------------------------

    fn aggregate(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let Some(function) = parts.first() else { return Val::unknown() };
        let op = rule_operator(function.as_rule()).unwrap_or("count");
        let args = self.eval_all(function);
        let mut out = self.apply(pair, op, &args);
        if out.is_unknown() {
            return out;
        }
        let over = parts.iter().find(|x| x.as_rule() == Rule::aggregate_over);
        let window = parts.iter().find(|x| x.as_rule() == Rule::window_sql_over);
        let ordered = window.is_some_and(|x| children(x).iter().any(|y| y.as_rule() == Rule::window_sql_order));
        if ordered {
            out.kind = Kind::NavigationWindow;
            out.purpose = Purpose::Property;
            out.is_metric = false;
            return out;
        }
        let all_rows = over.is_some_and(|x| children(x).iter().any(|y| y.as_rule() == Rule::aggregate_all));
        let partitioned = window.is_some_and(|x| !children(x).is_empty());
        let by = (over.is_some() && !all_rows) || partitioned;
        if over.is_some() || window.is_some() {
            out.kind = Kind::Aggregate { by };
            out.is_metric = true;
        }
        out
    }

    fn group_by(&mut self, pair: &Pair<Rule>) -> Val {
        let parts = children(pair);
        let target = parts.first().map(|x| x.as_str()).unwrap_or_default();
        let name = target.split_ascii_whitespace().last().unwrap_or_default();
        let value = match self.lookup(name) {
            Some(concept) => self.concept_value(&concept),
            None => return self.fail(pair, format!("Undefined concept: {name}"), &[]),
        };
        self.apply(pair, "group", &[value])
    }

    fn window(&mut self, pair: &Pair<Rule>) -> Val {
        let Some(inner) = children(pair).into_iter().next() else { return Val::unknown() };
        let parts = children(&inner);
        let keyword = parts
            .first()
            .map(|x| x.as_str().trim().trim_end_matches('(').trim().to_ascii_lowercase())
            .unwrap_or_default();
        let content = parts.iter().find(|x| x.as_rule() == Rule::expr).map(|x| self.eval(x));
        if keyword == "row_number" {
            let args: Vec<Val> = content.into_iter().collect();
            return self.fail(pair, ROW_NUMBER_REMOVED.to_string(), &args);
        }
        let ty = match keyword.as_str() {
            "rank" | "dense_rank" => DataType::with_traits(INTEGER, &["rank"]),
            "count" => INTEGER,
            _ => content.as_ref().map(|x| x.ty.clone()).unwrap_or(UNKNOWN),
        };
        let kind = match keyword.as_str() {
            "rank" | "dense_rank" => Kind::NumberingWindow,
            _ => Kind::NavigationWindow,
        };
        let args: Vec<Val> = content.into_iter().collect();
        let mut out = Val::new(ty, kind, Purpose::Property).inherit(&args);
        out.is_metric = false;
        out
    }

    // ---- functions --------------------------------------------------------

    fn case(&mut self, pair: &Pair<Rule>) -> Val {
        let mut all = Vec::new();
        let mut branches = Vec::new();
        for part in children(pair) {
            match part.as_rule() {
                Rule::fcase_when | Rule::fcase_simple_when | Rule::fcase_else => {
                    let values = self.eval_all(&part);
                    branches.extend(values.last().cloned());
                    all.extend(values);
                }
                _ => all.push(self.eval(&part)),
            }
        }
        match case_type(&branches) {
            Ok(ty) => Val::new(ty, Kind::Function("case"), Purpose::Property).inherit(&all),
            Err(message) => self.fail(pair, message, &all),
        }
    }

    fn array_function(&mut self, pair: &Pair<Rule>, op: &'static str) -> Val {
        let parts = children(pair);
        let Some(source) = parts.first() else { return Val::unknown() };
        let source = self.eval(source);
        let element = match source.ty.untraited() {
            DataType::Array { value } => (**value).clone(),
            _ => UNKNOWN,
        };
        let Some(lambda) = parts.iter().find(|x| x.as_rule() == Rule::transform_lambda) else {
            return Val::unknown();
        };
        let mapped = self.lambda(lambda, element);
        let last = parts.last().filter(|x| x.as_rule() == Rule::expr).map(|x| self.eval(x));
        let filler = Val::literal(STRING, "", false);
        let args = match (op, last) {
            ("array_reduce", Some(initial)) => {
                vec![source, filler.clone(), filler.clone(), mapped, initial]
            }
            _ => vec![source, filler, mapped],
        };
        self.apply(pair, op, &args)
    }

    fn argument(&mut self, pair: &Pair<Rule>) -> Option<Val> {
        Some(match pair.as_rule() {
            Rule::DATE_PART => date_part(pair.as_str()),
            Rule::HASH_TYPE => Val::literal(STRING, pair.as_str(), false),
            Rule::ordering | Rule::CURRENT_DATE | Rule::CURRENT_DATETIME | Rule::CURRENT_TIMESTAMP => {
                return None
            }
            Rule::data_type => type_arg(self.data_type(pair)),
            _ => self.eval(pair),
        })
    }

    fn function_call(&mut self, pair: &Pair<Rule>) -> Val {
        let Some(op) = rule_operator(pair.as_rule()) else {
            let name = rule_name(pair.as_rule());
            return self.fail(pair, format!("{name} is not typed"), &[]);
        };
        let args: Vec<Val> = children(pair).iter().filter_map(|x| self.argument(x)).collect();
        self.apply(pair, op, &args)
    }

    fn subquery(&mut self, pair: &Pair<Rule>) -> Val {
        let Some(select) = children(pair).into_iter().next() else { return Val::unknown() };
        let (line, column) = pair.line_col();
        let scope = format!("_subquery_{line}_{column}");
        let outer = self.rowset.replace(scope);
        let outputs = self.select_statement(&select);
        self.rowset = outer;
        let found = outputs.first().and_then(|x| self.out.get(x)).cloned();
        match found {
            Some(concept) => {
                let mut out = self.concept_value(&concept);
                out.kind = Kind::Subquery(concept.address);
                out
            }
            None => self.fail(pair, "Subquery has no output".to_string(), &[]),
        }
    }

    pub(crate) fn eval(&mut self, pair: &Pair<Rule>) -> Val {
        match pair.as_rule() {
            Rule::conditional | Rule::_and_conditional => self.logical(pair),
            Rule::condition_parenthetical => match children(pair).first() {
                Some(inner) => {
                    let inner = self.eval(inner);
                    let mut out = inner.clone();
                    out.kind = Kind::Paren(Box::new(inner));
                    out
                }
                None => Val::unknown(),
            },
            Rule::condition_parenthetical_not | Rule::fnot => {
                let values = self.eval_all(pair);
                boolean(&values)
            }
            Rule::expr => self.comparison(pair),
            Rule::sum_operator | Rule::product_operator => self.binary_chain(pair),
            Rule::power_operator => self.power(pair),
            Rule::access_chain => self.access_chain(pair),
            Rule::paren_group => self.paren_group(pair),
            Rule::scalar_subquery => self.subquery(pair),
            Rule::literal
            | Rule::neg_literal
            | Rule::string_lit
            | Rule::signed_int_lit
            | Rule::signed_float_lit
            | Rule::int_lit => self.literal(pair),
            Rule::concept_lit | Rule::IDENTIFIER => self.concept_ref(pair),
            Rule::filter_item => {
                let parts = self.eval_all(pair);
                match parts.as_slice() {
                    [content, condition] => Self::filter(content.clone(), condition.clone()),
                    _ => Val::unknown(),
                }
            }
            Rule::r#where | Rule::subselect_where => match children(pair).first() {
                Some(inner) => self.eval(inner),
                None => Val::unknown(),
            },
            Rule::attr_access_paren => {
                let args = self.eval_all(pair);
                self.apply(pair, "attr_access", &args)
            }
            Rule::custom_function => {
                let parts = children(pair);
                let name = parts.first().map(|x| x.as_str().to_string()).unwrap_or_default();
                let args: Vec<Val> = parts.iter().skip(1).map(|x| self.eval(x)).collect();
                self.custom_call(pair, &name, args)
            }
            Rule::aggregate_functions => self.aggregate(pair),
            Rule::aggregate_by => self.group_by(pair),
            Rule::window_item => self.window(pair),
            Rule::fgroup | Rule::fdistinct => {
                let args: Vec<Val> = children(pair)
                    .iter()
                    .filter(|x| x.as_rule() == Rule::expr)
                    .map(|x| self.eval(x))
                    .collect();
                self.apply(pair, "group", &args)
            }
            Rule::subselect => {
                let args: Vec<Val> = children(pair)
                    .iter()
                    .filter(|x| matches!(x.as_rule(), Rule::expr | Rule::subselect_where))
                    .map(|x| self.eval(x))
                    .collect();
                let ty = args.first().map(|x| x.ty.clone()).unwrap_or(UNKNOWN);
                Val::new(DataType::array(ty), Kind::Subselect, Purpose::Property).inherit(&args)
            }
            Rule::fcase | Rule::fcase_simple => self.case(pair),
            Rule::fcast => {
                let parts = children(pair);
                match (parts.first(), parts.get(1)) {
                    (Some(source), Some(target)) => {
                        let source = self.eval(source);
                        self.cast(pair, source, target)
                    }
                    _ => Val::unknown(),
                }
            }
            Rule::farray_transform => self.array_function(pair, "array_transform"),
            Rule::farray_filter => self.array_function(pair, "array_filter"),
            Rule::farray_reduce => self.array_function(pair, "array_reduce"),
            _ => self.function_call(pair),
        }
    }
}

impl DataType {
    /// A declared type's base as a concept would carry it under the trait.
    fn untraited_validated(&self) -> DataType {
        match self.untraited() {
            DataType::Validated { ty, .. } => (**ty).clone(),
            other => other.clone(),
        }
    }
}
