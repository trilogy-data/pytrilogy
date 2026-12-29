mod parser;
mod resolver;
mod directory_resolver;
mod fd_closure;
mod graph;
mod network_search;
mod trilogy_parser;
mod semantic;
#[cfg(feature = "python")]
pub mod python_bindings;

// The pest parser over the full Trilogy grammar. Exported because
// `ParseError::PestError` already surfaces `Rule` in its public signature —
// without this a consumer cannot name that type, let alone match on it — and
// because the raw parse tree is the reason non-Python tooling wants the crate.
pub use trilogy_parser::{
    parse_bounded, rule_calls, Rule, TrilogyParser, MAX_NESTING_DEPTH, NESTING_LIMIT_MESSAGE,
};

pub use parser::{
    parse_file, parse_imports, AddressKind, DatasourceDeclaration, ImportStatement, ParseError,
    ParsedFile, PersistMode, PersistStatement,
};
pub use resolver::{
    DatasourceInfo, DependencyGraph, FileNode, ImportInfo, ImportResolver, PersistInfo,
    ResolveError,
};
pub use directory_resolver::{
    collect_preql_files, process_directory_with_imports, build_edges, DirectoryGraph, Edge,
    EdgeReason, FileInfo,
};
pub use fd_closure::{AddressId, FdIndex, FdRow};
pub use graph::{ComputedNode, GraphCore, NodeName};
pub use network_search::{enumerate_covers, CandidateSpec, LimitKind, NetworkSpec};
pub use semantic::{
    function_output_type, BridgeArg, resolve_concepts, resolve_concepts_in_file, ConceptInfo, ConceptOrigin, DataType, Derivation,
    Diagnostic, FileSystemLoader, Purpose, Resolution, ScalarType, SourceLoader, StructField,
    ValueRange,
};
