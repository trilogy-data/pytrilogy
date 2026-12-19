// Semantic resolution of a Trilogy file: each concept it defines, resolved
// through to its datatype, without python.

pub(crate) mod bridge;
mod expr;
mod functions;
mod resolver;
mod stdlib;
mod types;

pub use functions::{Derivation, Purpose};
pub use resolver::{
    resolve_concepts, resolve_concepts_in_file, ConceptInfo, ConceptOrigin, Diagnostic,
    FileSystemLoader, Resolution, SourceLoader,
};
pub use types::{DataType, ScalarType, StructField, ValueRange};
