use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::exceptions::PyAttributeError;
use pyo3::types::{PyDict, PyFrozenSet, PyList, PySet, PyString};
use std::convert::Infallible;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;

use crate::fd_closure::{AddressId, FdIndex, FdRow};
use crate::graph::{ComputedNode, GraphCore, NodeName};
use crate::network_search::{enumerate_covers, CandidateSpec, LimitKind, NetworkSpec};
use crate::resolver::ImportResolver;
use crate::semantic::{function_output_type, resolve_concepts, BridgeArg, FileSystemLoader};
use crate::trilogy_parser::{
    parse_trilogy_syntax, parse_trilogy_syntax_calls, parse_trilogy_syntax_count,
    parse_trilogy_syntax_tuple, PestNode, PestToken,
};

/// Python module for PreQL import resolution
#[pymodule]
fn _preql_import_resolver(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyImportResolver>()?;
    m.add_class::<PyGraphCore>()?;
    m.add_class::<PyFdIndex>()?;
    m.add_class::<PestNode>()?;
    m.add_class::<PestToken>()?;
    m.add_function(wrap_pyfunction!(parse_trilogy_syntax, m)?)?;
    m.add_function(wrap_pyfunction!(parse_trilogy_syntax_tuple, m)?)?;
    m.add_function(wrap_pyfunction!(parse_trilogy_syntax_count, m)?)?;
    m.add_function(wrap_pyfunction!(parse_trilogy_syntax_calls, m)?)?;
    m.add_function(wrap_pyfunction!(enumerate_network_covers, m)?)?;
    m.add_function(wrap_pyfunction!(unique_by_attr, m)?)?;
    m.add_function(wrap_pyfunction!(resolve_concepts_json, m)?)?;
    m.add_function(wrap_pyfunction!(function_output_type_json, m)?)?;
    Ok(())
}

/// Every concept `text` defines, resolved to its datatype, as the JSON the
/// `concepts` CLI command prints for one file. `path` is the file the text
/// is from; its imports are read from beside it.
#[pyfunction]
#[pyo3(signature = (text, path=None, internal=false))]
fn resolve_concepts_json(text: &str, path: Option<PathBuf>, internal: bool) -> PyResult<String> {
    let mut resolved = resolve_concepts(text, path.as_deref(), &FileSystemLoader)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    resolved.concepts.retain(|x| internal || !x.is_internal());
    serde_json::to_string(&resolved)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

/// The JSON datatype `operator` returns over `args`, each a
/// `(datatype json, literal, null, falsy, text)`; `drops` lists the
/// operators each trait is shed on. The typing rules python's function
/// factory delegates to.
#[pyfunction]
fn function_output_type_json(
    operator: &str,
    args: Vec<(String, bool, bool, bool, Option<String>)>,
    drops: Vec<(String, Vec<String>)>,
) -> PyResult<String> {
    let args: Vec<BridgeArg> = args
        .into_iter()
        .map(|(datatype, literal, null, falsy, text)| BridgeArg { datatype, literal, null, falsy, text })
        .collect();
    function_output_type(operator, &args, drops).map_err(pyo3::exceptions::PyValueError::new_err)
}

/// `trilogy.utility.unique` for an attribute name: the first item holding
/// each value of `name` (`default` where an item has no such attribute), in
/// first-seen order.
#[pyfunction]
fn unique_by_attr<'py>(
    py: Python<'py>,
    inputs: &Bound<'py, PyList>,
    name: &Bound<'py, PyString>,
    default: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyList>> {
    let out = PyList::empty(py);
    let seen = PySet::empty(py)?;
    for item in inputs.iter() {
        let key = match item.getattr(name) {
            Ok(key) => key,
            Err(e) if e.is_instance_of::<PyAttributeError>(py) => default.clone(),
            Err(e) => return Err(e),
        };
        if !seen.contains(&key)? {
            seen.add(key)?;
            out.append(item)?;
        }
    }
    Ok(out)
}

/// The v4 network-search enumeration walk (`_enumerate_covers`). Takes the
/// search-facing labels of a `SourceNetwork` as plain data and returns the
/// emitted covers (node-name lists, in emission order) plus which budget
/// truncated the walk (`"cover_limit"` / `"state_limit"`), if any.
#[allow(clippy::type_complexity)]
#[pyfunction]
fn enumerate_network_covers(
    terminals: Vec<String>,
    candidates: Vec<(
        String,
        Vec<(String, bool)>,
        Vec<String>,
        bool,
        Vec<(String, Vec<String>)>,
    )>,
    axis_families: Vec<(String, Vec<Vec<String>>)>,
    join_requirements: Vec<(String, Vec<String>, Vec<String>)>,
    subsumed_arms: Vec<(String, String)>,
    cover_limit: usize,
    state_limit: usize,
) -> (Vec<Vec<String>>, Option<&'static str>) {
    let spec = NetworkSpec {
        terminals,
        candidates: candidates
            .into_iter()
            .map(|(node, bindings, grain, partial_is_full, owes)| CandidateSpec {
                node,
                bindings,
                grain,
                partial_is_full,
                owes,
            })
            .collect(),
        axis_families,
        join_requirements,
        subsumed_arms,
        cover_limit,
        state_limit,
    };
    let (covers, limit) = enumerate_covers(&spec);
    let limit = limit.map(|kind| match kind {
        LimitKind::Covers => "cover_limit",
        LimitKind::States => "state_limit",
    });
    (covers, limit)
}

/// A node name as python's own string, under the hash python caches on it.
#[derive(Clone)]
struct PyName {
    name: PyBackedStr,
    hash: isize,
}

impl FromPyObject<'_> for PyName {
    fn extract_bound(name: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self { name: name.extract()?, hash: name.hash()? })
    }
}

impl<'py> IntoPyObject<'py> for PyName {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = Infallible;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        self.name.into_pyobject(py)
    }
}

impl NodeName for PyName {
    fn as_str(&self) -> &str {
        &self.name
    }
}

impl PartialEq for PyName {
    fn eq(&self, other: &Self) -> bool {
        let (left, right): (&str, &str) = (&self.name, &other.name);
        std::ptr::eq(left, right) || left == right
    }
}

impl Eq for PyName {}

impl Hash for PyName {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_isize(self.hash);
    }
}
#[pyclass]
#[derive(Clone)]
struct PyGraphCore {
    graph: GraphCore<PyName>,
}

#[pymethods]
impl PyGraphCore {
    #[new]
    fn new(directed: bool) -> Self {
        Self {
            graph: GraphCore::new(directed),
        }
    }

    fn directed(&self) -> bool {
        self.graph.directed()
    }

    fn add_node(&mut self, node: PyName) {
        self.graph.add_node(node);
    }

    fn has_node(&self, node: PyName) -> bool {
        self.graph.has_node(&node)
    }

    fn add_edge(&mut self, left: PyName, right: PyName) {
        self.graph.add_edge(left, right);
    }

    fn add_nodes(&mut self, nodes: Vec<PyName>) {
        self.graph.add_nodes(nodes);
    }

    fn add_edges(&mut self, edges: Vec<(PyName, PyName)>) {
        self.graph.add_edges(edges);
    }

    fn has_edge(&self, left: PyName, right: PyName) -> bool {
        self.graph.has_edge(&left, &right)
    }

    fn remove_node(&mut self, node: PyName) {
        self.graph.remove_node(&node);
    }

    fn remove_nodes(&mut self, nodes: Vec<PyName>) {
        self.graph.remove_nodes(nodes);
    }

    fn remove_edges(&mut self, edges: Vec<(PyName, PyName)>) {
        self.graph.remove_edges(edges);
    }

    fn nodes(&self) -> Vec<PyName> {
        self.graph.nodes()
    }

    fn edges(&self) -> Vec<(PyName, PyName)> {
        self.graph.edges()
    }

    fn neighbors(&self, node: PyName) -> Vec<PyName> {
        self.graph.neighbors(&node)
    }

    fn predecessors(&self, node: PyName) -> Vec<PyName> {
        self.graph.predecessors(&node)
    }

    fn successors(&self, node: PyName) -> Vec<PyName> {
        self.graph.successors(&node)
    }

    fn all_neighbors(&self, node: PyName) -> Vec<PyName> {
        self.graph.all_neighbors(&node)
    }

    fn in_degree(&self, node: PyName) -> usize {
        self.graph.in_degree(&node)
    }

    fn out_degree(&self, node: PyName) -> usize {
        self.graph.out_degree(&node)
    }

    fn clone_graph(&self) -> Self {
        self.clone()
    }

    fn induced_subgraph(&self, nodes: Vec<PyName>) -> Self {
        Self {
            graph: self.graph.induced_subgraph(nodes),
        }
    }

    fn to_undirected_graph(&self) -> Self {
        Self {
            graph: self.graph.to_undirected_graph(),
        }
    }

    fn connected_components(&self) -> Vec<Vec<PyName>> {
        self.graph.connected_components()
    }

    fn component_ids<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let ids = PyDict::new(py);
        for (node, id) in self.graph.component_ids() {
            ids.set_item(&node.name, id)?;
        }
        Ok(ids)
    }

    fn detach_derivations(
        &mut self,
        reads: PyRef<'_, PyGraphCore>,
        derivations: Vec<(PyName, Vec<PyName>, Vec<PyName>)>,
        readable: Vec<PyName>,
        relations: Vec<(PyName, PyName)>,
    ) {
        let derivations: Vec<ComputedNode<PyName>> = derivations
            .into_iter()
            .map(|(node, skipped, unrelated)| ComputedNode { node, skipped, unrelated })
            .collect();
        self.graph
            .detach_derivations(&reads.graph, &derivations, &readable, &relations);
    }

    fn is_weakly_connected(&self) -> bool {
        self.graph.is_weakly_connected()
    }

    fn topological_sort(&self) -> PyResult<Vec<PyName>> {
        self.graph
            .topological_sort()
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(e))
    }

    fn strongly_connected_components(&self) -> Vec<Vec<PyName>> {
        self.graph.strongly_connected_components()
    }

    fn shortest_path(&self, source: PyName, target: PyName) -> Option<Vec<PyName>> {
        self.graph.shortest_path(&source, &target)
    }

    fn shortest_path_length(&self, source: PyName, target: PyName) -> Option<usize> {
        self.graph.shortest_path_length(&source, &target)
    }

    fn ego_graph_nodes(&self, center: PyName, radius: usize) -> Vec<PyName> {
        self.graph.ego_graph_nodes(&center, radius)
    }

    fn multi_source_dijkstra_path(
        &self,
        sources: Vec<PyName>,
        weights: Vec<(PyName, PyName, f64)>,
    ) -> PyResult<Vec<(PyName, Vec<PyName>)>> {
        self.graph
            .multi_source_dijkstra_path(sources, weights)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(e))
    }

    fn steiner_tree_nodes(
        &self,
        terminals: Vec<PyName>,
        weights: Vec<(PyName, PyName, f64)>,
    ) -> PyResult<Vec<PyName>> {
        self.graph
            .steiner_tree_nodes(terminals, weights)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(e))
    }
}

/// `FdIndex` over address strings. Closures hand back the strings they were
/// given, whose hashes python has already computed.
#[pyclass]
struct PyFdIndex {
    index: FdIndex,
    ids: Py<PyDict>,
    addresses: Vec<Py<PyAny>>,
}

/// The dense id of `address`, minted on first sight.
fn intern(
    ids: &Bound<'_, PyDict>,
    addresses: &mut Vec<Py<PyAny>>,
    address: &Bound<'_, PyAny>,
) -> PyResult<AddressId> {
    if let Some(id) = ids.get_item(address)? {
        return id.extract();
    }
    let id = addresses.len();
    ids.set_item(address, id)?;
    addresses.push(address.clone().unbind());
    Ok(id)
}

fn intern_all<C: FromIterator<AddressId>>(
    ids: &Bound<'_, PyDict>,
    addresses: &mut Vec<Py<PyAny>>,
    group: &Bound<'_, PyAny>,
) -> PyResult<C> {
    group
        .try_iter()?
        .map(|address| intern(ids, addresses, &address?))
        .collect()
}

#[pymethods]
impl PyFdIndex {
    /// `rows` are `(target, grain, keys)`, `concepts` each environment key
    /// with its concept's address and pseudonyms, `blocked` a padded key
    /// member with those it cannot reach.
    #[new]
    fn new(
        py: Python<'_>,
        rows: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        concepts: Vec<(Bound<'_, PyAny>, Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        blocked: &Bound<'_, PyDict>,
    ) -> PyResult<Self> {
        let ids = PyDict::new(py);
        let mut addresses = Vec::new();
        let keys = concepts
            .iter()
            .map(|(key, _, _)| intern(&ids, &mut addresses, key))
            .collect::<PyResult<Vec<_>>>()?;
        let rows = rows
            .iter()
            .map(|(target, grain, keys)| {
                Ok(FdRow {
                    target: intern(&ids, &mut addresses, target)?,
                    grain: intern_all(&ids, &mut addresses, grain)?,
                    keys: intern_all(&ids, &mut addresses, keys)?,
                })
            })
            .collect::<PyResult<Vec<_>>>()?;
        let mut index = FdIndex::new(rows);
        for (&key, (_, address, pseudonyms)) in keys.iter().zip(&concepts) {
            let mut names: Vec<AddressId> = intern_all(&ids, &mut addresses, pseudonyms)?;
            names.push(intern(&ids, &mut addresses, address)?);
            for name in names {
                if name != key {
                    index.add_name(key, name);
                    index.add_name(name, key);
                }
            }
        }
        for (address, group) in blocked {
            let address = intern(&ids, &mut addresses, &address)?;
            index.set_blocked(address, intern_all(&ids, &mut addresses, &group)?);
        }
        Ok(Self { index, ids: ids.unbind(), addresses })
    }

    /// Every address given so far.
    fn addresses(&self, py: Python<'_>) -> Vec<Py<PyAny>> {
        self.addresses.iter().map(|a| a.clone_ref(py)).collect()
    }

    fn add_names(
        &mut self,
        py: Python<'_>,
        address: &Bound<'_, PyAny>,
        names: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let ids = self.ids.bind(py);
        let address = intern(ids, &mut self.addresses, address)?;
        for name in names.try_iter()? {
            let name = intern(ids, &mut self.addresses, &name?)?;
            self.index.add_name(address, name);
        }
        Ok(())
    }

    fn closure<'py>(
        &mut self,
        py: Python<'py>,
        seed: &Bound<'py, PyAny>,
        grainless: bool,
        padded: bool,
    ) -> PyResult<Bound<'py, PyFrozenSet>> {
        let ids = self.ids.bind(py);
        let seed: Vec<AddressId> = intern_all(ids, &mut self.addresses, seed)?;
        let reached = self.index.closure(&seed, grainless, padded);
        PyFrozenSet::new(py, reached.iter().map(|id| &self.addresses[*id]))
    }
}

/// Python wrapper for ImportResolver
#[pyclass]
struct PyImportResolver {
    resolver: ImportResolver,
}

#[pymethods]
impl PyImportResolver {
    #[new]
    fn new() -> Self {
        PyImportResolver {
            resolver: ImportResolver::new(),
        }
    }

    /// Resolve dependencies for a file and return the dependency graph
    fn resolve(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyAny>> {
        let path_buf = PathBuf::from(path);

        let graph = self
            .resolver
            .resolve(&path_buf)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(format!("Resolve error: {}", e)))?;

        let result = pyo3::types::PyDict::new(py);

        // Add root
        result.set_item("root", graph.root.to_string_lossy().to_string())?;

        // Add order (list of file paths in execution order)
        let order = PyList::empty(py);
        for file_path in &graph.order {
            order.append(file_path.to_string_lossy().to_string())?;
        }
        result.set_item("order", order)?;

        // Add files (detailed info about each file)
        let files = pyo3::types::PyDict::new(py);
        for (path, node) in &graph.files {
            let node_dict = pyo3::types::PyDict::new(py);

            node_dict.set_item("path", node.path.to_string_lossy().to_string())?;
            node_dict.set_item("relative_path", node.relative_path.to_string_lossy().to_string())?;

            // imports
            let imports = PyList::empty(py);
            for import in &node.imports {
                let import_dict = pyo3::types::PyDict::new(py);
                import_dict.set_item("raw_path", &import.raw_path)?;
                import_dict.set_item("alias", &import.alias)?;
                import_dict.set_item("is_stdlib", import.is_stdlib)?;
                if let Some(resolved_path) = &import.resolved_path {
                    import_dict.set_item("resolved_path", resolved_path.to_string_lossy().to_string())?;
                }
                imports.append(import_dict)?;
            }
            node_dict.set_item("imports", imports)?;

            // datasources
            let datasources = PyList::empty(py);
            for ds in &node.datasources {
                let ds_dict = pyo3::types::PyDict::new(py);
                ds_dict.set_item("name", &ds.name)?;
                datasources.append(ds_dict)?;
            }
            node_dict.set_item("datasources", datasources)?;

            // persists
            let persists = PyList::empty(py);
            for persist in &node.persists {
                let persist_dict = pyo3::types::PyDict::new(py);
                persist_dict.set_item("mode", &persist.mode)?;
                persist_dict.set_item("target_datasource", &persist.target_datasource)?;
                persists.append(persist_dict)?;
            }
            node_dict.set_item("persists", persists)?;

            // dependency lists
            let import_dependencies = PyList::empty(py);
            for dep in &node.import_dependencies {
                import_dependencies.append(dep.to_string_lossy().to_string())?;
            }
            node_dict.set_item("import_dependencies", import_dependencies)?;

            let updates_datasources = PyList::empty(py);
            for ds in &node.updates_datasources {
                updates_datasources.append(ds)?;
            }
            node_dict.set_item("updates_datasources", updates_datasources)?;

            let declares_datasources = PyList::empty(py);
            for ds in &node.declares_datasources {
                declares_datasources.append(ds)?;
            }
            node_dict.set_item("declares_datasources", declares_datasources)?;

            let depends_on_datasources = PyList::empty(py);
            for ds in &node.depends_on_datasources {
                depends_on_datasources.append(ds)?;
            }
            node_dict.set_item("depends_on_datasources", depends_on_datasources)?;

            files.set_item(path.to_string_lossy().to_string(), node_dict)?;
        }
        result.set_item("files", files)?;

        // Add datasource_declarations
        let declarations = pyo3::types::PyDict::new(py);
        for (ds_name, declaring_path) in &graph.datasource_declarations {
            declarations.set_item(ds_name, declaring_path.to_string_lossy().to_string())?;
        }
        result.set_item("datasource_declarations", declarations)?;

        // Add datasource_updaters
        let updaters = pyo3::types::PyDict::new(py);
        for (ds_name, updater_paths) in &graph.datasource_updaters {
            let paths_list = PyList::empty(py);
            for updater_path in updater_paths {
                paths_list.append(updater_path.to_string_lossy().to_string())?;
            }
            updaters.set_item(ds_name, paths_list)?;
        }
        result.set_item("datasource_updaters", updaters)?;

        // Add warnings
        let warnings = PyList::empty(py);
        for warning in &graph.warnings {
            warnings.append(warning)?;
        }
        result.set_item("warnings", warnings)?;

        Ok(result.into_any().unbind())
    }

    /// Get just the dependency order for a file
    fn resolve_order(&mut self, path: &str) -> PyResult<Vec<String>> {
        let path_buf = PathBuf::from(path);

        let graph = self
            .resolver
            .resolve(&path_buf)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(format!("Resolve error: {}", e)))?;

        Ok(graph
            .order
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect())
    }

    /// Resolve dependencies for all files in a directory
    fn resolve_directory(&mut self, py: Python<'_>, dir_path: &str, recursive: bool) -> PyResult<Py<PyAny>> {
        use crate::directory_resolver::{collect_preql_files, process_directory_with_imports, build_edges, EdgeReason};

        let dir = PathBuf::from(dir_path);
        if !dir.is_dir() {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                format!("{} is not a directory", dir_path)
            ));
        }

        let initial_files = collect_preql_files(&dir, recursive)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyIOError, _>(format!("Failed to read directory: {}", e)))?;

        if initial_files.is_empty() {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                format!("No .preql files found in {}", dir_path)
            ));
        }

        // Process directory with transitive import discovery
        let graph = process_directory_with_imports(initial_files)
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyValueError, _>(e))?;

        // Build edges
        let edges = build_edges(&graph);

        // Convert to Python objects
        let result = PyDict::new(py);
        let edges_list = PyList::empty(py);
        let files_list = PyList::empty(py);
        let warnings_list = PyList::empty(py);

        // Add files with debug info
        let files_info_dict = PyDict::new(py);
        for file_info in graph.files.values() {
            files_list.append(file_info.path.to_string_lossy().to_string())?;
            let info_dict = PyDict::new(py);
            let ds_list = PyList::empty(py);
            for ds in &file_info.datasources {
                ds_list.append(ds)?;
            }
            info_dict.set_item("datasources", ds_list)?;
            let persist_list = PyList::empty(py);
            for p in &file_info.persists {
                persist_list.append(p)?;
            }
            info_dict.set_item("persists", persist_list)?;
            files_info_dict.set_item(file_info.path.to_string_lossy().to_string(), info_dict)?;
        }
        result.set_item("files_info", files_info_dict)?;

        // Add edges
        for edge in edges {
            let edge_dict = PyDict::new(py);
            edge_dict.set_item("from", edge.from.to_string_lossy().to_string())?;
            edge_dict.set_item("to", edge.to.to_string_lossy().to_string())?;

            let reason_dict = PyDict::new(py);
            match edge.reason {
                EdgeReason::Import => {
                    reason_dict.set_item("type", "import")?;
                }
                EdgeReason::PersistBeforeDeclare { datasource } => {
                    reason_dict.set_item("type", "persist_before_declare")?;
                    reason_dict.set_item("datasource", datasource)?;
                }
                EdgeReason::TransitivePersistOrder {
                    upstream_datasource,
                    downstream_datasource,
                } => {
                    reason_dict.set_item("type", "transitive_persist_order")?;
                    reason_dict.set_item("upstream_datasource", upstream_datasource)?;
                    reason_dict.set_item("downstream_datasource", downstream_datasource)?;
                }
            }
            edge_dict.set_item("reason", reason_dict)?;
            edges_list.append(edge_dict)?;
        }

        // Add warnings
        for warning in graph.warnings {
            warnings_list.append(warning)?;
        }

        result.set_item("directory", dir.to_string_lossy().to_string())?;
        result.set_item("files", files_list)?;
        result.set_item("edges", edges_list)?;
        result.set_item("warnings", warnings_list)?;

        Ok(result.into_any().unbind())
    }
}
