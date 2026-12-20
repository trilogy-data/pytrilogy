// Statement-level resolution: every concept a file declares, derives, selects
// or imports, with its datatype resolved. A port of the declaration half of
// `trilogy/parsing/v2`; expressions are typed in `expr.rs`.

use super::functions::*;
use super::stdlib;
use super::types::*;
use crate::parser::ParseError;
use crate::trilogy_parser::{parse_bounded, Rule};
use pest::iterators::Pair;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::rc::Rc;

pub const DEFAULT_NAMESPACE: &str = "local";
pub const ALL_ROWS_ADDRESS: &str = "__preql_internal.all_rows";

/// Where a concept came from in the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConceptOrigin {
    /// `key x int;`, `property x.y string;`, `properties ...`
    Declared,
    /// `auto x <- ...;`, `const`, `param`
    Derived,
    /// `select ... -> x`
    Select,
    /// An output of `with r as ...`
    Rowset,
    /// `parent.year`, derived on first use
    AutoDerived,
    /// Bound by a datasource but defined nowhere: its type is unknown
    Undefined,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConceptInfo {
    pub address: String,
    pub namespace: String,
    pub name: String,
    pub datatype: DataType,
    /// `datatype` as it is written in Trilogy source.
    pub datatype_text: String,
    pub purpose: Purpose,
    pub derivation: Derivation,
    pub origin: ConceptOrigin,
    pub nullable: bool,
    /// Declared with `--`: bound by datasources, never named by an author.
    pub hidden: bool,
    pub description: Option<String>,
    /// The file an imported concept was declared in; `None` for this file.
    pub source: Option<String>,
    pub line: usize,
    pub column: usize,
    #[serde(skip)]
    pub(crate) grain_empty: bool,
    #[serde(skip)]
    pub(crate) aggregate_by: bool,
}

impl ConceptInfo {
    pub(crate) fn query_grained(&self) -> bool {
        self.grain_empty
            && (self.derivation == Derivation::Aggregate || self.purpose == Purpose::Metric)
    }

    /// A name the author did not write: a rowset's hidden alias, a virtual.
    pub fn is_internal(&self) -> bool {
        self.hidden || self.name.starts_with('_') || self.namespace.starts_with('_')
    }

    pub(crate) fn parent(&self) -> Parent {
        Parent {
            address: self.address.clone(),
            purpose: self.purpose,
            constant: self.derivation == Derivation::Constant,
            query_grained: self.query_grained(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Diagnostic {
    pub message: String,
    pub line: usize,
    pub column: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FunctionDef {
    pub params: Vec<(String, Option<String>)>,
    pub body: String,
    /// The namespace the body's own names resolve in.
    pub namespace: Option<String>,
}

/// Everything one file resolves to.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Resolution {
    pub concepts: Vec<ConceptInfo>,
    pub diagnostics: Vec<Diagnostic>,
    #[serde(skip)]
    pub(crate) index: HashMap<String, usize>,
    #[serde(skip)]
    pub(crate) types: HashMap<String, CustomType>,
    #[serde(skip)]
    pub(crate) functions: HashMap<String, FunctionDef>,
    #[serde(skip)]
    pub(crate) rowsets: HashSet<String>,
}

impl Resolution {
    pub fn get(&self, address: &str) -> Option<&ConceptInfo> {
        candidates(address)
            .iter()
            .find_map(|x| self.index.get(x))
            .map(|i| &self.concepts[*i])
            .filter(|x| !x.hidden)
    }

    /// The concepts an author can name, internal ones left out.
    pub fn visible(&self) -> impl Iterator<Item = &ConceptInfo> {
        self.concepts.iter().filter(|x| !x.is_internal())
    }

    /// A second top-level definition of a name is ignored, as python does.
    pub(crate) fn declare(&mut self, concept: ConceptInfo) {
        if !self.index.contains_key(&concept.address) {
            self.insert(concept);
        }
    }

    pub(crate) fn insert(&mut self, concept: ConceptInfo) {
        match self.index.get(&concept.address) {
            Some(i) => self.concepts[*i] = concept,
            None => {
                self.index.insert(concept.address.clone(), self.concepts.len());
                self.concepts.push(concept);
            }
        }
    }
}

impl TypeLookup for Resolution {
    fn custom_type(&self, name: &str) -> Option<&CustomType> {
        self.types.get(name)
    }
}

fn candidates(address: &str) -> Vec<String> {
    let prefix = format!("{DEFAULT_NAMESPACE}.");
    match address.strip_prefix(&prefix) {
        Some(bare) => vec![address.to_string(), bare.to_string()],
        None => vec![address.to_string(), format!("{prefix}{address}")],
    }
}

pub(crate) fn with_namespace(address: &str, namespace: &str) -> String {
    if address == ALL_ROWS_ADDRESS {
        return address.to_string();
    }
    match address.split_once('.') {
        Some((DEFAULT_NAMESPACE, name)) => format!("{namespace}.{name}"),
        _ => format!("{namespace}.{address}"),
    }
}

fn split_address(address: &str) -> (String, String) {
    match address.rsplit_once('.') {
        Some((namespace, name)) => (namespace.to_string(), name.to_string()),
        None => (DEFAULT_NAMESPACE.to_string(), address.to_string()),
    }
}

/// Reads the text of an imported file. A path is always normalized and
/// absolute-or-relative exactly as the importing file's directory was given.
pub trait SourceLoader {
    fn load(&self, path: &Path) -> Option<String>;
}

pub struct FileSystemLoader;

impl SourceLoader for FileSystemLoader {
    fn load(&self, path: &Path) -> Option<String> {
        std::fs::read_to_string(path).ok()
    }
}

/// In-memory sources keyed by path, for callers with no filesystem (a UI
/// holding a workspace's files).
impl SourceLoader for HashMap<PathBuf, String> {
    fn load(&self, path: &Path) -> Option<String> {
        self.get(path).cloned()
    }
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir if out.file_name().is_some() => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub(crate) struct Session<'a> {
    loader: &'a dyn SourceLoader,
    modules: HashMap<String, Rc<Resolution>>,
    in_flight: Vec<String>,
}

#[derive(Clone)]
enum Location {
    File(PathBuf),
    Std(String),
}

impl Location {
    fn key(&self) -> String {
        match self {
            Location::File(path) => path.to_string_lossy().to_string(),
            Location::Std(name) => format!("std:{name}"),
        }
    }
}

/// A top-level concept statement not yet resolved: a later statement may be
/// read by an earlier one.
struct Pending<'i> {
    pair: Pair<'i, Rule>,
    names: Vec<String>,
    state: PendingState,
}

#[derive(PartialEq)]
enum PendingState {
    Waiting,
    Running,
    Done,
}

pub(crate) struct Resolver<'i, 's, 'a> {
    pub out: Resolution,
    session: &'s mut Session<'a>,
    directory: Option<PathBuf>,
    in_stdlib: bool,
    pending: Vec<Pending<'i>>,
    /// The rowset whose body is being read: its select aliases are private.
    pub rowset: Option<String>,
    /// Function parameters in scope, innermost last.
    pub scopes: Vec<HashMap<String, Val>>,
    /// The namespace a called function's own names resolve in.
    pub call_namespace: Vec<Option<String>>,
}

pub(crate) fn children<'i>(pair: &Pair<'i, Rule>) -> Vec<Pair<'i, Rule>> {
    pair.clone().into_inner().collect()
}

fn find<'i>(pair: &Pair<'i, Rule>, rule: Rule) -> Option<Pair<'i, Rule>> {
    pair.clone().into_inner().find(|x| x.as_rule() == rule)
}

pub(crate) fn string_value(pair: &Pair<Rule>) -> String {
    match pair.clone().into_inner().next() {
        Some(inner) if inner.as_rule() == Rule::MULTILINE_STRING => {
            let text = inner.as_str();
            text[3..text.len() - 3].to_string()
        }
        Some(inner) => inner.as_str().to_string(),
        None => String::new(),
    }
}

fn rowset_alias(rowset: &str, name: &str) -> String {
    format!("_{rowset}_{name}")
}

/// What an expression becomes as a concept.
pub(crate) struct Shape {
    pub purpose: Purpose,
    pub derivation: Derivation,
    pub grain_empty: bool,
    pub aggregate_by: bool,
}

impl<'i, 's, 'a> Resolver<'i, 's, 'a> {
    pub fn diagnose(&mut self, pair: &Pair<Rule>, message: impl Into<String>) {
        let (line, column) = pair.line_col();
        self.out.diagnostics.push(Diagnostic { message: message.into(), line, column });
    }

    // ---- lookup -----------------------------------------------------------

    fn stored(&self, address: &str) -> Option<&ConceptInfo> {
        let mut names = Vec::new();
        if let Some(rowset) = &self.rowset {
            let bare = address.strip_prefix("local.").unwrap_or(address);
            if !bare.contains('.') {
                names.push(format!("{DEFAULT_NAMESPACE}.{}", rowset_alias(rowset, bare)));
            }
        }
        names.extend(candidates(address));
        names
            .iter()
            .find_map(|x| self.out.index.get(x))
            .map(|i| &self.out.concepts[*i])
            .filter(|x| !x.hidden)
    }

    /// The concept `address` names, resolving a later declaration or deriving
    /// `parent.year` on first use.
    pub fn lookup(&mut self, address: &str) -> Option<ConceptInfo> {
        if let Some(found) = self.stored(address) {
            return Some(found.clone());
        }
        let name = address.rsplit('.').next().unwrap_or(address).to_string();
        let waiting: Vec<usize> = (0..self.pending.len())
            .filter(|i| {
                self.pending[*i].state == PendingState::Waiting
                    && self.pending[*i].names.contains(&name)
            })
            .collect();
        for i in waiting {
            self.run_pending(i);
        }
        if let Some(found) = self.stored(address) {
            return Some(found.clone());
        }
        self.auto_derive(address)
            .or_else(|| self.rowset_shorthand(address))
            .or_else(|| self.property_sibling(address))
    }

    /// `key.prop` for a property declared as `property key.prop`, which
    /// lives beside its key, not under it.
    fn property_sibling(&self, address: &str) -> Option<ConceptInfo> {
        let (key, name) = address.rsplit_once('.')?;
        let key = self.stored(key)?;
        self.stored(&format!("{}.{name}", key.namespace)).cloned()
    }

    fn bound_by_datasource(&mut self, address: &str) -> bool {
        let hidden = candidates(address)
            .iter()
            .any(|x| self.out.index.get(x).is_some_and(|i| self.out.concepts[*i].hidden));
        hidden || self.lookup(address).is_some()
    }

    /// `rs.col` for the one output `rs.<...>.col` of a rowset.
    fn rowset_shorthand(&self, address: &str) -> Option<ConceptInfo> {
        let wanted: Vec<&str> = address.split('.').collect();
        if wanted.len() < 2 || !self.out.rowsets.contains(wanted[0]) {
            return None;
        }
        let matches = |held: &str| {
            let mut left = wanted.iter();
            let mut next = left.next();
            for part in held.split('.') {
                if next == Some(&part) {
                    next = left.next();
                }
            }
            next.is_none()
        };
        let prefix = format!("{}.", wanted[0]);
        let mut found = self
            .out
            .concepts
            .iter()
            .filter(|x| x.address.starts_with(&prefix) && matches(&x.address));
        match (found.next(), found.next()) {
            (Some(only), None) => Some(only.clone()),
            _ => None,
        }
    }

    fn auto_derive(&mut self, address: &str) -> Option<ConceptInfo> {
        let (parent_address, suffix) = address.rsplit_once('.')?;
        let op = operator(suffix)?;
        let valid = single_argument_inputs(op)?;
        let parent = self.lookup(parent_address)?;
        if !valid.is_empty() && !valid.contains(&parent.datatype.base_scalar_for_set()?) {
            return None;
        }
        let arg = self.concept_value(&parent);
        let value = call(op, &[arg], &self.out).ok()?;
        let aggregate = is_aggregate(op);
        let purpose = match () {
            _ if aggregate => Purpose::Metric,
            _ if parent.purpose == Purpose::Constant => Purpose::Constant,
            _ => value.purpose,
        };
        let derivation = match () {
            _ if op == "alias" => Derivation::Basic,
            _ => Derivation::Root,
        };
        let concept = ConceptInfo {
            address: format!("{}.{}.{}", parent.namespace, parent.name, suffix),
            namespace: parent.namespace.clone(),
            name: format!("{}.{}", parent.name, suffix),
            datatype_text: value.ty.to_string(),
            datatype: value.ty,
            purpose,
            derivation,
            origin: ConceptOrigin::AutoDerived,
            nullable: false,
            hidden: false,
            description: None,
            source: parent.source.clone(),
            line: parent.line,
            column: parent.column,
            grain_empty: aggregate,
            aggregate_by: false,
        };
        self.out.insert(concept.clone());
        Some(concept)
    }

    pub fn concept_value(&self, concept: &ConceptInfo) -> Val {
        let purpose = if concept.purpose == Purpose::Metric && concept.aggregate_by {
            Purpose::Property
        } else {
            concept.purpose
        };
        let mut out =
            Val::new(concept.datatype.clone(), Kind::Concept(concept.address.clone()), purpose);
        out.parents = vec![concept.parent()];
        out
    }

    // ---- declarations -----------------------------------------------------

    fn concept(
        &self,
        pair: &Pair<Rule>,
        address: (String, String),
        datatype: DataType,
        origin: ConceptOrigin,
        shape: Shape,
    ) -> ConceptInfo {
        let (line, column) = pair.line_col();
        let (namespace, name) = address;
        ConceptInfo {
            address: format!("{namespace}.{name}"),
            namespace,
            name,
            datatype_text: datatype.to_string(),
            datatype,
            purpose: shape.purpose,
            derivation: shape.derivation,
            origin,
            nullable: find(pair, Rule::concept_nullable_modifier).is_some(),
            hidden: origin != ConceptOrigin::Select
                && find(pair, Rule::select_hide_modifier).is_some(),
            description: find(pair, Rule::metadata).and_then(|x| description(&x)),
            source: None,
            line,
            column,
            grain_empty: shape.grain_empty,
            aggregate_by: shape.aggregate_by,
        }
    }

    fn declared_type(&mut self, pair: &Pair<Rule>) -> DataType {
        let found = pair
            .clone()
            .into_inner()
            .find(|x| matches!(x.as_rule(), Rule::data_type | Rule::validated_type));
        match found {
            Some(node) => self.data_type(&node),
            None => UNKNOWN,
        }
    }

    fn root_shape(purpose: Purpose) -> Shape {
        Shape {
            purpose,
            derivation: if purpose == Purpose::Constant {
                Derivation::Constant
            } else {
                Derivation::Root
            },
            grain_empty: purpose == Purpose::Metric,
            aggregate_by: false,
        }
    }

    fn concept_declaration(&mut self, pair: &Pair<Rule>) {
        let purpose = match find(pair, Rule::PURPOSE) {
            Some(token) => declared_purpose(token.as_str()),
            None => Purpose::Key,
        };
        let Some(name) = find(pair, Rule::IDENTIFIER) else { return };
        let datatype = self.declared_type(pair);
        let concept = self.concept(
            pair,
            split_address(name.as_str()),
            datatype,
            ConceptOrigin::Declared,
            Self::root_shape(purpose),
        );
        self.out.declare(concept);
    }

    /// The namespace and name a `parent.name` or `<a, b>.name` property lands in.
    fn property_target(&mut self, pair: &Pair<Rule>) -> Option<(String, String)> {
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::prop_ident | Rule::prop_ident_wildcard => {
                    let name = children(&child).last()?.as_str().to_string();
                    return Some((DEFAULT_NAMESPACE.to_string(), name));
                }
                Rule::IDENTIFIER => {
                    let (parent, name) = child.as_str().rsplit_once('.')?;
                    let namespace = match self.lookup(parent) {
                        Some(found) => found.namespace,
                        None => {
                            self.diagnose(&child, format!("Undefined concept: {parent}"));
                            split_address(parent).0
                        }
                    };
                    return Some((namespace, name.to_string()));
                }
                _ => {}
            }
        }
        None
    }

    fn property_declaration(&mut self, pair: &Pair<Rule>) {
        let Some(target) = self.property_target(pair) else {
            self.diagnose(pair, "Property declaration must be qualified with a parent key");
            return;
        };
        let purpose = if find(pair, Rule::UNIQUE).is_some() {
            Purpose::UniqueProperty
        } else {
            Purpose::Property
        };
        let datatype = self.declared_type(pair);
        let shape = Self::root_shape(purpose);
        let concept = self.concept(pair, target, datatype, ConceptOrigin::Declared, shape);
        self.out.declare(concept);
    }

    fn properties_declaration(&mut self, pair: &Pair<Rule>) {
        let Some(list) = find(pair, Rule::inline_property_list) else { return };
        for item in list.into_inner().filter(|x| x.as_rule() == Rule::inline_property) {
            let Some(name) = find(&item, Rule::IDENTIFIER) else { continue };
            let datatype = self.declared_type(&item);
            let concept = self.concept(
                &item,
                (DEFAULT_NAMESPACE.to_string(), name.as_str().to_string()),
                datatype,
                ConceptOrigin::Declared,
                Self::root_shape(Purpose::Property),
            );
            self.out.declare(concept);
        }
    }

    fn parameter_declaration(&mut self, pair: &Pair<Rule>) {
        let Some(name) = find(pair, Rule::IDENTIFIER) else { return };
        // a parameter is typed by the value bound to it: a decimal is `numeric`
        let datatype = match self.declared_type(pair) {
            DataType::Numeric { .. } => NUMERIC,
            other => other,
        };
        let (_, name) = split_address(name.as_str());
        let concept = self.concept(
            pair,
            (DEFAULT_NAMESPACE.to_string(), name),
            datatype,
            ConceptOrigin::Derived,
            Shape { derivation: Derivation::Root, ..Self::root_shape(Purpose::Constant) },
        );
        self.out.declare(concept);
    }

    /// Whether `value` reads a metric: inline, or through a concept that
    /// takes the grain of whatever selects it.
    fn reads_metric(value: &Val) -> bool {
        value.is_metric || value.parents.iter().any(|x| x.query_grained)
    }

    fn row_parents(value: &Val) -> usize {
        value.parents.iter().filter(|x| !x.constant && !x.query_grained).count()
    }

    fn function_shape(op: &str, value: &Val) -> Shape {
        let metric = Self::reads_metric(value);
        let rows = Self::row_parents(value);
        let all_constant =
            !value.parents.is_empty() && value.parents.iter().all(|x| x.constant);
        let purpose = match () {
            _ if metric => Purpose::Metric,
            _ if ONE_TO_MANY.contains(&op) => value.purpose,
            _ if rows == 0 => Purpose::Constant,
            _ => value.purpose,
        };
        let derivation = match op {
            "group" => Derivation::GroupTo,
            _ if is_aggregate(op) => Derivation::Aggregate,
            "union" => Derivation::Union,
            _ if ONE_TO_MANY.contains(&op) => Derivation::Unnest,
            "recurse_edge" => Derivation::Recursive,
            "constant" | "current_date" | "current_datetime" => Derivation::Constant,
            _ if all_constant => Derivation::Constant,
            _ => Derivation::Basic,
        };
        Shape { purpose, derivation, grain_empty: rows == 0 || is_aggregate(op), aggregate_by: false }
    }

    /// python `arbitrary_to_concept`: the purpose and derivation of a concept
    /// defined as `value`.
    pub(crate) fn shape(&self, value: &Val) -> Shape {
        let plain = |purpose, derivation| Shape {
            purpose,
            derivation,
            grain_empty: false,
            aggregate_by: false,
        };
        match &value.kind {
            Kind::Function(op) => Self::function_shape(op, value),
            Kind::Aggregate { by } => Shape {
                purpose: Purpose::Metric,
                derivation: Derivation::Aggregate,
                grain_empty: !by,
                aggregate_by: *by,
            },
            Kind::NumberingWindow => plain(Purpose::Property, Derivation::Window),
            Kind::NavigationWindow => plain(value.purpose, Derivation::Window),
            Kind::Filter(_) => plain(Purpose::Property, Derivation::Filter),
            Kind::Subselect => plain(Purpose::Property, Derivation::Subselect),
            Kind::Predicate => {
                let purpose = match () {
                    _ if Self::reads_metric(value) => Purpose::Metric,
                    _ if Self::row_parents(value) == 0 => Purpose::Constant,
                    _ => Purpose::Property,
                };
                Shape {
                    purpose,
                    derivation: Derivation::Basic,
                    grain_empty: Self::row_parents(value) == 0,
                    aggregate_by: false,
                }
            }
            Kind::Paren(inner) => match inner.kind {
                Kind::Concept(_) => Self::function_shape("alias", &alias_of(inner, false)),
                _ => self.shape(inner),
            },
            Kind::Concept(_) | Kind::Subquery(_) => Self::function_shape("alias", value),
            Kind::Unknown => plain(Purpose::Property, Derivation::Basic),
            Kind::Null | Kind::Literal | Kind::Collection | Kind::DatePart => Shape {
                purpose: Purpose::Constant,
                derivation: Derivation::Constant,
                grain_empty: true,
                aggregate_by: false,
            },
        }
    }

    fn derivation_target(&mut self, pair: &Pair<Rule>, property: bool) -> (String, String) {
        if property {
            if let Some(target) = self.property_target(pair) {
                return target;
            }
        }
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::prop_ident | Rule::prop_ident_wildcard => {
                    let name = children(&child).last().map(|x| x.as_str()).unwrap_or_default();
                    return (DEFAULT_NAMESPACE.to_string(), name.to_string());
                }
                Rule::IDENTIFIER => return split_address(child.as_str()),
                _ => {}
            }
        }
        (DEFAULT_NAMESPACE.to_string(), String::new())
    }

    fn concept_derivation(&mut self, pair: &Pair<Rule>) {
        let declared = pair.clone().into_inner().find_map(|x| match x.as_rule() {
            Rule::PURPOSE => Some(declared_purpose(x.as_str())),
            Rule::PROPERTY => Some(Purpose::Property),
            _ => None,
        });
        let target = self.derivation_target(pair, declared == Some(Purpose::Property));
        let Some(body) = find(pair, Rule::conditional) else { return };
        let mut value = self.eval(&body);
        while let Kind::Paren(inner) = value.kind {
            value = *inner;
        }
        if let Kind::Concept(_) = value.kind {
            // `auto y <- x` is an alias function: a property unless it reads a metric
            value = alias_of(&value, false);
        }
        let mut shape = self.shape(&value);
        if declared == Some(Purpose::Key) {
            shape.purpose = Purpose::Key;
            shape.grain_empty = false;
        }
        let concept = self.concept(pair, target, value.ty, ConceptOrigin::Derived, shape);
        self.out.declare(concept);
    }

    fn concept_statement(&mut self, pair: &Pair<Rule>) {
        let Some(inner) = pair.clone().into_inner().next() else { return };
        match inner.as_rule() {
            Rule::concept_declaration => self.concept_declaration(&inner),
            Rule::concept_property_declaration => self.property_declaration(&inner),
            Rule::concept_derivation => self.concept_derivation(&inner),
            Rule::parameter_declaration => self.parameter_declaration(&inner),
            Rule::properties_declaration => self.properties_declaration(&inner),
            _ => {}
        }
    }

    fn run_pending(&mut self, index: usize) {
        if self.pending[index].state != PendingState::Waiting {
            return;
        }
        self.pending[index].state = PendingState::Running;
        let pair = self.pending[index].pair.clone();
        // a declaration is resolved in the file's own scope, whoever asked
        let rowset = self.rowset.take();
        let scopes = std::mem::take(&mut self.scopes);
        let namespaces = std::mem::take(&mut self.call_namespace);
        self.concept_statement(&pair);
        self.rowset = rowset;
        self.scopes = scopes;
        self.call_namespace = namespaces;
        self.pending[index].state = PendingState::Done;
    }

    // ---- types and functions ----------------------------------------------

    fn type_declaration(&mut self, pair: &Pair<Rule>) {
        let Some(name) = find(pair, Rule::IDENTIFIER) else { return };
        let mut bases = Vec::new();
        let mut drop_on = Vec::new();
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::data_type | Rule::validated_type => bases.push(self.data_type(&child)),
                Rule::type_drop_clause => {
                    drop_on.extend(child.into_inner().map(|x| x.as_str().to_lowercase()))
                }
                _ => {}
            }
        }
        let name = name.as_str().to_string();
        self.out.types.insert(name.clone(), CustomType { name, bases, drop_on });
    }

    fn function_definition(&mut self, pair: &Pair<Rule>) {
        let Some(inner) = pair.clone().into_inner().next() else { return };
        if inner.as_rule() != Rule::raw_function {
            return;
        }
        let Some(name) = find(&inner, Rule::IDENTIFIER) else { return };
        let Some(body) = find(&inner, Rule::conditional) else { return };
        let mut params = Vec::new();
        if let Some(list) = find(&inner, Rule::function_binding_list) {
            for item in list.into_inner() {
                let Some(param) = find(&item, Rule::IDENTIFIER) else { continue };
                let default = find(&item, Rule::function_binding_default)
                    .and_then(|x| x.into_inner().next())
                    .map(|x| x.as_str().to_string());
                params.push((param.as_str().to_string(), default));
            }
        }
        self.out.functions.insert(
            name.as_str().to_string(),
            FunctionDef { params, body: body.as_str().to_string(), namespace: None },
        );
    }

    // ---- imports ----------------------------------------------------------

    fn import_location(&self, path: &[&str], dots: usize) -> Location {
        if path.first() == Some(&"std") {
            return Location::Std(path[1..].join("/"));
        }
        if self.in_stdlib {
            return Location::Std(path.join("/"));
        }
        let mut base = self.directory.clone().unwrap_or_default();
        for _ in 0..dots.saturating_sub(1) {
            base.push("..");
        }
        for part in path {
            base.push(part);
        }
        base.set_extension("preql");
        Location::File(normalize(&base))
    }

    fn import_statement(&mut self, pair: &Pair<Rule>) {
        let mut dots = 0;
        let mut names = Vec::new();
        let mut only: Option<Vec<String>> = None;
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::IMPORT_DOT => dots += 1,
                Rule::IDENTIFIER => names.push(child.as_str()),
                Rule::import_concepts => {
                    only = Some(child.into_inner().map(|x| x.as_str().to_string()).collect())
                }
                _ => {}
            }
        }
        let aliased = pair.as_str().split_ascii_whitespace().any(|x| x.eq_ignore_ascii_case("as"));
        let alias = if aliased && names.len() >= 2 { names.pop() } else { None };
        let Some(raw) = names.first() else { return };
        let path: Vec<&str> = raw.split('.').collect();
        let location = self.import_location(&path, dots);
        match load_module(self.session, &location) {
            Ok(module) => self.merge_import(&module, alias, only.as_deref(), &location),
            Err(message) => self.diagnose(pair, message),
        }
    }

    fn merge_import(
        &mut self,
        module: &Resolution,
        alias: Option<&str>,
        only: Option<&[String]>,
        location: &Location,
    ) {
        let rename = |address: &str| match alias {
            Some(alias) => with_namespace(address, alias),
            None => address.to_string(),
        };
        for concept in &module.concepts {
            if only.is_some_and(|names| !names.contains(&concept.name)) {
                continue;
            }
            let mut copy = concept.clone();
            copy.address = rename(&concept.address);
            (copy.namespace, copy.name) = match copy.address.rsplit_once('.') {
                // an auto-derived `parent.year` keeps its dotted name
                Some(_) if concept.name.contains('.') => {
                    let namespace = rename(&format!("{}.x", concept.namespace));
                    (namespace.trim_end_matches(".x").to_string(), concept.name.clone())
                }
                _ => split_address(&copy.address),
            };
            copy.source.get_or_insert_with(|| location.key());
            self.out.insert(copy);
        }
        for (name, declared) in &module.types {
            self.out.types.insert(rename(&format!("local.{name}")).replacen("local.", "", 1), declared.clone());
        }
        for (name, function) in &module.functions {
            let mut copy = function.clone();
            if let Some(alias) = alias {
                copy.namespace = Some(match &function.namespace {
                    Some(inner) => format!("{alias}.{inner}"),
                    None => alias.to_string(),
                });
            }
            self.out
                .functions
                .insert(rename(&format!("local.{name}")).replacen("local.", "", 1), copy);
        }
    }

    // ---- selects and rowsets ----------------------------------------------

    /// One select item: the address of the concept it outputs, if any.
    fn select_item(&mut self, pair: &Pair<Rule>) -> Option<String> {
        let transform = find(pair, Rule::select_transform)?;
        let parts = children(&transform);
        let value = self.eval(parts.first()?);
        let alias = parts.iter().find(|x| x.as_rule() == Rule::IDENTIFIER);
        let Some(alias) = alias else {
            return match &value.kind {
                Kind::Concept(address) => Some(address.clone()),
                _ => self.anonymous_output(&transform, value),
            };
        };
        let (namespace, mut name) = split_address(alias.as_str());
        if let (Some(rowset), true) = (&self.rowset, namespace == DEFAULT_NAMESPACE) {
            name = rowset_alias(rowset, &name);
        }
        let value = select_transformation(value);
        let shape = self.shape(&value);
        let concept =
            self.concept(&transform, (namespace, name), value.ty, ConceptOrigin::Select, shape);
        let address = concept.address.clone();
        let replaceable = match self.out.index.get(&address) {
            Some(i) => self.out.concepts[*i].origin == ConceptOrigin::Select,
            None => true,
        };
        if replaceable {
            self.out.insert(concept);
        }
        Some(address)
    }

    /// An unaliased expression is a query-scoped virtual concept: kept out of
    /// the visible set, but a rowset can still re-expose it.
    fn anonymous_output(&mut self, pair: &Pair<Rule>, value: Val) -> Option<String> {
        let (line, column) = pair.line_col();
        let name = format!("_virt_select_{line}_{column}");
        let value = select_transformation(value);
        let shape = self.shape(&value);
        let concept = self.concept(
            pair,
            (DEFAULT_NAMESPACE.to_string(), name),
            value.ty,
            ConceptOrigin::Select,
            shape,
        );
        let address = concept.address.clone();
        self.out.insert(concept);
        Some(address)
    }

    pub(crate) fn select_statement(&mut self, pair: &Pair<Rule>) -> Vec<String> {
        let Some(list) = find(pair, Rule::select_list) else { return Vec::new() };
        let items: Vec<Pair<Rule>> =
            list.into_inner().filter(|x| x.as_rule() == Rule::select_item).collect();
        let mut outputs: Vec<Option<String>> = vec![None; items.len()];
        // an item may read an alias a later item defines: those are read last
        let mut deferred = Vec::new();
        for (index, item) in items.iter().enumerate() {
            match self.try_select_item(item) {
                Some(output) => outputs[index] = output,
                None => deferred.push(index),
            }
        }
        for index in deferred {
            outputs[index] = self.select_item(&items[index]);
        }
        self.read_clauses(pair);
        outputs.into_iter().flatten().collect()
    }

    /// Read `item`; `None` if it reads a name nothing defines yet, with
    /// whatever it defined taken back so a second read starts clean.
    fn try_select_item(&mut self, item: &Pair<Rule>) -> Option<Option<String>> {
        let (diagnostics, concepts) = (self.out.diagnostics.len(), self.out.concepts.len());
        let output = self.select_item(item);
        let missing = self.out.diagnostics[diagnostics..]
            .iter()
            .any(|x| x.message.starts_with("Undefined concept"));
        if !missing {
            return Some(output);
        }
        self.out.diagnostics.truncate(diagnostics);
        for dropped in self.out.concepts.drain(concepts..) {
            self.out.index.remove(&dropped.address);
        }
        None
    }

    /// The filters and ordering of a select: read for what they resolve
    /// (`created_at.year`) and for what they cannot.
    fn read_clauses(&mut self, pair: &Pair<Rule>) {
        for clause in pair.clone().into_inner() {
            match clause.as_rule() {
                Rule::where_series | Rule::having | Rule::order_by | Rule::order_list
                | Rule::r#where => self.read_clauses(&clause),
                Rule::conditional | Rule::expr => {
                    self.eval(&clause);
                }
                Rule::ORDER_IDENTIFIER => {
                    let name = clause.as_str().trim();
                    if self.lookup(name).is_none() {
                        self.diagnose(&clause, format!("Undefined concept: {name}"));
                    }
                }
                _ => {}
            }
        }
    }

    fn output_concept(
        &mut self,
        pair: &Pair<Rule>,
        name: &str,
        datatype: DataType,
        derivation: Derivation,
    ) -> String {
        let name = match &self.rowset {
            Some(rowset) => rowset_alias(rowset, name),
            None => name.to_string(),
        };
        let shape = Shape {
            purpose: Purpose::Property,
            derivation,
            grain_empty: false,
            aggregate_by: false,
        };
        let concept = self.concept(
            pair,
            (DEFAULT_NAMESPACE.to_string(), name),
            datatype,
            ConceptOrigin::Select,
            shape,
        );
        let address = concept.address.clone();
        self.out.insert(concept);
        address
    }

    fn align_item(&mut self, pair: &Pair<Rule>) -> Option<String> {
        let names: Vec<Pair<Rule>> =
            pair.clone().into_inner().filter(|x| x.as_rule() == Rule::IDENTIFIER).collect();
        let (alias, sources) = names.split_first()?;
        let mut datatypes = Vec::new();
        for source in sources {
            match self.lookup(source.as_str()) {
                Some(found) => datatypes.push(found.datatype),
                None => self.diagnose(source, format!("Undefined concept: {}", source.as_str())),
            }
        }
        let merged = datatypes
            .iter()
            .find(|x| matches!(x, DataType::Trait { .. }))
            .cloned()
            .unwrap_or_else(|| merge_datatypes(&datatypes));
        Some(self.output_concept(pair, alias.as_str(), merged, Derivation::Multiselect))
    }

    /// A select, or a `merge ... align ...` of several: its output addresses.
    fn select_chain(&mut self, pair: &Pair<Rule>) -> Vec<String> {
        let parts = children(pair);
        let mut outputs = Vec::new();
        for part in parts.iter().filter(|x| x.as_rule() == Rule::select_statement) {
            outputs = self.select_statement(part);
        }
        let Some(align) = parts.iter().find(|x| x.as_rule() == Rule::align_clause) else {
            return outputs;
        };
        let mut merged: Vec<String> = align
            .clone()
            .into_inner()
            .filter(|x| x.as_rule() == Rule::align_item)
            .filter_map(|x| self.align_item(&x))
            .collect();
        if let Some(derive) = parts.iter().find(|x| x.as_rule() == Rule::derive_clause) {
            for item in derive.clone().into_inner() {
                let inner = children(&item);
                let (Some(body), Some(name)) = (inner.first(), inner.last()) else { continue };
                let value = self.eval(body);
                merged.push(self.output_concept(
                    &item,
                    name.as_str(),
                    value.ty,
                    Derivation::Multiselect,
                ));
            }
        }
        merged
    }

    fn rowset_statement(&mut self, pair: &Pair<Rule>) {
        let parts = children(pair);
        let (Some(name), Some(body)) = (parts.first(), parts.get(1)) else { return };
        let rowset = name.as_str().to_string();
        let outer = self.rowset.replace(rowset.clone());
        let outputs = match body.as_rule() {
            Rule::select_chain => self.select_chain(body),
            _ => self.tvf_invocation(body),
        };
        self.rowset = outer;
        self.expose_rowset(pair, &rowset, &outputs);
    }

    /// Each output of a rowset's body, re-exposed as `rowset.name`.
    pub(crate) fn expose_rowset(&mut self, pair: &Pair<Rule>, rowset: &str, outputs: &[String]) {
        let (line, column) = pair.line_col();
        self.out.rowsets.insert(rowset.to_string());
        let hidden = rowset_alias(rowset, "");
        for address in outputs {
            let Some(source) = self.out.get(address).cloned() else { continue };
            let name = source.name.strip_prefix(&hidden).unwrap_or(&source.name).to_string();
            let namespace = if source.namespace == DEFAULT_NAMESPACE {
                rowset.to_string()
            } else {
                format!("{rowset}.{}", source.namespace)
            };
            self.out.insert(ConceptInfo {
                address: format!("{namespace}.{name}"),
                namespace,
                name,
                derivation: Derivation::Rowset,
                origin: ConceptOrigin::Rowset,
                source: None,
                line,
                column,
                grain_empty: false,
                ..source
            });
        }
    }

    /// `union((select ...), ...) -> (a, b)` and its siblings: the outputs the
    /// signature names, typed position by position from the arms.
    pub(crate) fn tvf_invocation(&mut self, pair: &Pair<Rule>) -> Vec<String> {
        let mut arms: Vec<Vec<String>> = Vec::new();
        let mut signature = None;
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::tvf_rel_arg => {
                    if let Some(select) = find(&child, Rule::select_statement) {
                        arms.push(self.select_statement(&select));
                    }
                }
                Rule::tvf_output => signature = Some(child),
                _ => {}
            }
        }
        let Some(signature) = signature else {
            return arms.into_iter().next().unwrap_or_default();
        };
        let items: Vec<Pair<Rule>> =
            signature.into_inner().filter(|x| x.as_rule() == Rule::tvf_output_item).collect();
        let mut outputs = Vec::new();
        for (position, item) in items.iter().enumerate() {
            let Some(name) = find(item, Rule::IDENTIFIER) else { continue };
            let declared = find(item, Rule::data_type)
                .or_else(|| find(item, Rule::validated_type))
                .map(|x| self.data_type(&x));
            let datatypes: Vec<DataType> = arms
                .iter()
                .filter_map(|arm| arm.get(position))
                .filter_map(|address| self.out.get(address))
                .map(|x| x.datatype.clone())
                .collect();
            let datatype = declared.unwrap_or_else(|| {
                datatypes
                    .iter()
                    .find(|x| matches!(x, DataType::Trait { .. }))
                    .cloned()
                    .unwrap_or_else(|| merge_datatypes(&datatypes))
            });
            let purpose = match find(item, Rule::PURPOSE) {
                Some(token) => declared_purpose(token.as_str()),
                None => Purpose::Key,
            };
            let address =
                self.output_concept(item, name.as_str(), datatype, Derivation::TvfUnion);
            if let Some(i) = self.out.index.get(&address) {
                self.out.concepts[*i].purpose = purpose;
            }
            outputs.push(address);
        }
        outputs
    }

    /// The concepts a datasource binds: `created_at.date` is derived by being
    /// bound, and a name defined nowhere is held as an unknown.
    fn datasource(&mut self, pair: &Pair<Rule>) {
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::column_assignment_list | Rule::column_assignment => self.datasource(&child),
                Rule::concept_assignment => {
                    let Some(name) = find(&child, Rule::IDENTIFIER) else { continue };
                    if !self.bound_by_datasource(name.as_str()) {
                        self.undefined(&name);
                    }
                }
                _ => {}
            }
        }
    }

    fn undefined(&mut self, name: &Pair<Rule>) {
        self.diagnose(name, format!("Undefined concept: {}", name.as_str()));
        let shape = Shape {
            purpose: Purpose::Unknown,
            derivation: Derivation::Root,
            grain_empty: false,
            aggregate_by: false,
        };
        let address = split_address(name.as_str());
        let concept = self.concept(name, address, UNKNOWN, ConceptOrigin::Undefined, shape);
        self.out.declare(concept);
    }

    fn statement(&mut self, pair: &Pair<Rule>) {
        match pair.as_rule() {
            Rule::datasource => self.datasource(pair),
            Rule::concept => {
                let index = self
                    .pending
                    .iter()
                    .position(|x| x.pair.as_span().start() == pair.as_span().start());
                if let Some(index) = index {
                    self.run_pending(index);
                }
            }
            Rule::select_chain => {
                self.select_chain(pair);
            }
            Rule::rowset_derivation_statement => self.rowset_statement(pair),
            Rule::tvf_select_statement | Rule::tvf_statement => {
                for child in pair.clone().into_inner() {
                    match child.as_rule() {
                        Rule::select_statement => {
                            self.select_statement(&child);
                        }
                        Rule::tvf_spread => {
                            children(&child).iter().for_each(|x| {
                                self.tvf_invocation(x);
                            });
                        }
                        Rule::tvf_output | Rule::where_series | Rule::having | Rule::order_by
                        | Rule::limit => {}
                        _ => {
                            self.tvf_invocation(&child);
                        }
                    }
                }
            }
            Rule::persist_statement | Rule::copy_statement | Rule::show_statement => {
                self.nested_selects(pair);
            }
            _ => {}
        }
    }

    fn nested_selects(&mut self, pair: &Pair<Rule>) {
        for child in pair.clone().into_inner() {
            match child.as_rule() {
                Rule::select_statement => {
                    self.select_statement(&child);
                }
                Rule::full_persist | Rule::persist_statement => self.nested_selects(&child),
                _ => {}
            }
        }
    }

    fn run(&mut self, start: Pair<'i, Rule>) {
        let statements: Vec<Pair<Rule>> = start
            .into_inner()
            .flat_map(|top| match top.as_rule() {
                Rule::block => children(&top),
                Rule::show_statement => vec![top],
                _ => Vec::new(),
            })
            .collect();
        for statement in &statements {
            match statement.as_rule() {
                Rule::import_statement | Rule::selective_import_statement => {
                    self.import_statement(statement)
                }
                Rule::self_import_statement => {
                    self.diagnose(statement, "self import is not resolved here")
                }
                Rule::type_declaration => self.type_declaration(statement),
                Rule::function => self.function_definition(statement),
                Rule::concept => self.pending.push(Pending {
                    names: declared_names(statement),
                    pair: statement.clone(),
                    state: PendingState::Waiting,
                }),
                _ => {}
            }
        }
        for statement in &statements {
            self.statement(statement);
        }
    }
}

/// `value` as a select output: a bare reference keeps its concept's purpose.
fn select_transformation(value: Val) -> Val {
    match value.kind {
        Kind::Concept(_) | Kind::Subquery(_) => alias_of(&value, true),
        Kind::Predicate => {
            let mut out = value.clone();
            out.kind = Kind::Paren(Box::new(value));
            out
        }
        Kind::Literal | Kind::Collection | Kind::Null | Kind::DatePart => {
            Val::new(value.ty, Kind::Function("constant"), Purpose::Constant)
        }
        _ => value,
    }
}

/// An alias function over a concept reference. A select output inherits the
/// concept's purpose; a derivation is a property of it.
fn alias_of(value: &Val, keep_purpose: bool) -> Val {
    let purpose = match value.parents.first() {
        Some(parent) if keep_purpose => parent.purpose,
        _ => Purpose::Property,
    };
    let mut out = Val::new(value.ty.clone(), Kind::Function("alias"), purpose);
    out.parents = value.parents.clone();
    out
}

fn declared_purpose(text: &str) -> Purpose {
    match text.to_ascii_lowercase().as_str() {
        "key" => Purpose::Key,
        "metric" => Purpose::Metric,
        _ => Purpose::Constant,
    }
}

fn description(metadata: &Pair<Rule>) -> Option<String> {
    let parts = children(metadata);
    let key = parts.first()?.as_str();
    (key == "description").then(|| parts.get(1).map(string_value))?
}

/// The final name segment of every concept a statement declares.
fn declared_names(pair: &Pair<Rule>) -> Vec<String> {
    let Some(inner) = pair.clone().into_inner().next() else { return Vec::new() };
    let last = |text: &str| text.rsplit('.').next().unwrap_or(text).to_string();
    if inner.as_rule() == Rule::properties_declaration {
        return find(&inner, Rule::inline_property_list)
            .into_iter()
            .flat_map(|x| x.into_inner())
            .filter_map(|x| find(&x, Rule::IDENTIFIER))
            .map(|x| last(x.as_str()))
            .collect();
    }
    inner
        .into_inner()
        .find_map(|x| match x.as_rule() {
            Rule::IDENTIFIER => Some(last(x.as_str())),
            Rule::prop_ident | Rule::prop_ident_wildcard => {
                children(&x).last().map(|name| last(name.as_str()))
            }
            _ => None,
        })
        .into_iter()
        .collect()
}

/// The datatypes a single-argument function accepts, for `parent.suffix`
/// auto-derivation; empty accepts any.
fn single_argument_inputs(op: &str) -> Option<&'static [ScalarType]> {
    use ScalarType::*;
    const NUMBERS: &[ScalarType] = &[Bigint, Double, Float, Integer, Number, Numeric];
    const INSTANTS: &[ScalarType] = &[Date, Datetime, Timestamp];
    const READ: &[ScalarType] = &[Date, Datetime, String, Timestamp];
    Some(match op {
        "alias" | "noop" | "parenthetical" | "count" | "count_distinct" | "grouping"
        | "prior" | "bool" | "random" | "constant" | "isnull" | "array_agg" | "any" => &[],
        "unnest" | "array_distinct" | "array_sum" => &[Array],
        "max" | "min" => &[
            Bigint, Bool, Date, Datetime, Double, Float, Integer, Number, Numeric, String,
            Timestamp,
        ],
        "map_keys" | "map_values" => &[Map],
        "abs" | "sqrt" | "floor" | "ceil" | "avg" | "stddev" | "variance" => NUMBERS,
        "ltrim" | "rtrim" | "upper" | "lower" | "hex" => &[String],
        "date" | "datetime" | "timestamp" | "second" | "minute" | "hour" | "day" | "week"
        | "month" | "quarter" | "day_of_week" => READ,
        "day_name" | "month_name" | "year" => INSTANTS,
        "len" => &[Array, Map, String],
        "sum" => &[Bigint, Bool, Double, Float, Integer, Number, Numeric],
        "bool_and" | "bool_or" => &[Bool],
        "unix_to_timestamp" => &[Bigint, Integer],
        "geo_from_text" => &[Bytes, String],
        "geo_x" | "geo_y" | "geo_centroid" => &[Geography],
        _ => return None,
    })
}

impl DataType {
    /// The scalar a python set of valid inputs matches this type as; a
    /// parameterized type matches none.
    fn base_scalar_for_set(&self) -> Option<ScalarType> {
        match self {
            DataType::Scalar { ty } => Some(*ty),
            DataType::Trait { ty, .. } => ty.base_scalar_for_set(),
            DataType::Validated { ty, .. } => match **ty {
                DataType::Scalar { ty } => Some(ty),
                _ => None,
            },
            _ => None,
        }
    }
}

fn load_module(session: &mut Session, location: &Location) -> Result<Rc<Resolution>, String> {
    let key = location.key();
    if let Some(found) = session.modules.get(&key) {
        return Ok(found.clone());
    }
    // a file already being read contributes nothing a second time, as in python
    if session.in_flight.contains(&key) {
        return Ok(Rc::new(Resolution::default()));
    }
    let (text, directory) = match location {
        Location::Std(name) => (
            stdlib::source(name).map(str::to_string).ok_or(format!("No stdlib module {name}"))?,
            None,
        ),
        Location::File(path) => (
            session.loader.load(path).ok_or(format!("Unable to import {}", path.display()))?,
            path.parent().map(Path::to_path_buf),
        ),
    };
    session.in_flight.push(key.clone());
    let in_stdlib = matches!(location, Location::Std(_));
    let resolved = resolve_in(session, &text, directory, in_stdlib);
    session.in_flight.pop();
    let module = Rc::new(resolved.map_err(|e| format!("Unable to parse {key}: {e}"))?);
    session.modules.insert(key, module.clone());
    Ok(module)
}

fn resolve_in(
    session: &mut Session,
    text: &str,
    directory: Option<PathBuf>,
    in_stdlib: bool,
) -> Result<Resolution, ParseError> {
    let mut pairs = parse_bounded(text).map_err(|e| *e)?;
    let start = pairs.next().ok_or(ParseError::InvalidImportStructure)?;
    let mut resolver = Resolver {
        out: Resolution::default(),
        session,
        directory,
        in_stdlib,
        pending: Vec::new(),
        rowset: None,
        scopes: Vec::new(),
        call_namespace: Vec::new(),
    };
    resolver.run(start);
    let mut seen = HashSet::new();
    resolver.out.diagnostics.retain(|x| seen.insert((x.line, x.column, x.message.clone())));
    Ok(resolver.out)
}

/// Resolve every concept `text` defines, with its datatype. `path` is the
/// file the text is from: its relative imports are read through `loader`
/// from beside it.
pub fn resolve_concepts(
    text: &str,
    path: Option<&Path>,
    loader: &dyn SourceLoader,
) -> Result<Resolution, ParseError> {
    let mut session = Session { loader, modules: HashMap::new(), in_flight: Vec::new() };
    let directory = path.and_then(Path::parent).map(Path::to_path_buf);
    resolve_in(&mut session, text, directory, false)
}

/// `resolve_concepts` for a file on disk.
pub fn resolve_concepts_in_file(path: &Path) -> Result<Resolution, ParseError> {
    let text = std::fs::read_to_string(path).map_err(|_| ParseError::InvalidImportStructure)?;
    resolve_concepts(&text, Some(path), &FileSystemLoader)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(text: &str) -> Resolution {
        resolve_concepts(text, None, &FileSystemLoader).unwrap()
    }

    fn typed(resolved: &Resolution, address: &str) -> String {
        resolved.get(address).unwrap().datatype_text.clone()
    }

    #[test]
    fn a_later_declaration_is_read_by_an_earlier_one() {
        let resolved = resolve("auto double <- base * 2;\nkey base int;");
        assert_eq!(typed(&resolved, "double"), "int");
        assert!(resolved.diagnostics.is_empty());
    }

    #[test]
    fn a_rowset_exposes_its_outputs_under_its_name() {
        let resolved = resolve(
            "key id int;\nproperty id.cost float;\nwith r as select id, sum(cost) -> total;\nauto more <- r.total + 1;",
        );
        assert_eq!(typed(&resolved, "r.total"), "float");
        assert_eq!(resolved.get("r.id").unwrap().derivation, Derivation::Rowset);
        assert_eq!(typed(&resolved, "more"), "float");
        assert!(resolved.get("total").is_none());
        assert!(resolved.visible().all(|x| !x.name.starts_with('_')));
    }

    #[test]
    fn a_trait_with_a_validator_narrows_its_base() {
        let resolved = resolve("import std.date;\nkey m int::month;");
        assert_eq!(typed(&resolved, "m"), "int[1..12]::month");
    }

    #[test]
    fn a_function_is_typed_by_its_body() {
        let resolved = resolve("key id int;\ndef pct(x) -> x / 100.0;\nauto p <- @pct(id);");
        assert_eq!(typed(&resolved, "p"), "float");
    }

    #[test]
    fn a_hidden_concept_cannot_be_named() {
        let resolved = resolve("key id int;\nproperties id (--secret string, shown string);");
        assert!(resolved.get("secret").is_none());
        assert_eq!(resolved.visible().count(), 2);
    }

    #[test]
    fn the_first_definition_of_a_name_wins() {
        let resolved = resolve("key a int;\nkey a string;");
        assert_eq!(typed(&resolved, "a"), "int");
    }

    #[test]
    fn a_select_item_reads_an_alias_defined_after_it() {
        let resolved = resolve("key id int;\nselect total / 2 -> half, count(id) -> total;");
        assert_eq!(typed(&resolved, "half"), "double");
        assert!(resolved.diagnostics.is_empty());
    }
}
