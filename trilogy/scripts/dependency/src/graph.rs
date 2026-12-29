use std::cmp::Ordering;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::Arc;

use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};

const FLOAT_TOLERANCE: f64 = 1e-9;

type NodeId = usize;

#[derive(Clone, Default)]
pub struct GraphCore {
    directed: bool,
    node_to_id: HashMap<Arc<str>, NodeId>,
    id_to_node: Vec<Arc<str>>,
    node_order: Vec<NodeId>,
    /// neighbors in insertion order, each once
    succ: Vec<Vec<NodeId>>,
    pred: Vec<Vec<NodeId>>,
}

#[derive(Copy, Clone)]
struct IndexState {
    cost: f64,
    node: NodeId,
}

impl Eq for IndexState {}

impl PartialEq for IndexState {
    fn eq(&self, other: &Self) -> bool {
        self.cost.total_cmp(&other.cost) == Ordering::Equal && self.node == other.node
    }
}

impl Ord for IndexState {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .cost
            .total_cmp(&self.cost)
            .then_with(|| other.node.cmp(&self.node))
    }
}

impl PartialOrd for IndexState {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A node computed from its inputs, for `GraphCore::detach_derivations`.
pub struct ComputedNode {
    pub node: String,
    /// inputs left as they are
    pub skipped: Vec<String>,
    /// inputs whose edges are dropped for good
    pub unrelated: Vec<String>,
}

impl GraphCore {
    pub fn new(directed: bool) -> Self {
        Self {
            directed,
            node_to_id: HashMap::default(),
            id_to_node: Vec::new(),
            node_order: Vec::new(),
            succ: Vec::new(),
            pred: Vec::new(),
        }
    }

    pub fn directed(&self) -> bool {
        self.directed
    }

    pub fn add_node(&mut self, node: &str) {
        if self.has_node(node) {
            return;
        }
        self.push_node(node.into());
    }

    fn push_node(&mut self, node: Arc<str>) -> NodeId {
        let id = self.id_to_node.len();
        self.node_to_id.insert(node.clone(), id);
        self.id_to_node.push(node);
        self.node_order.push(id);
        self.succ.push(Vec::new());
        self.pred.push(Vec::new());
        id
    }

    fn has_edge_ids(&self, left: NodeId, right: NodeId) -> bool {
        let (out, into) = (&self.succ[left], &self.pred[right]);
        if out.len() <= into.len() {
            out.contains(&right)
        } else {
            into.contains(&left)
        }
    }

    pub fn has_node(&self, node: &str) -> bool {
        self.node_to_id.contains_key(node)
    }

    pub fn add_edge(&mut self, left: &str, right: &str) {
        self.add_node(left);
        self.add_node(right);
        let left_id = self
            .node_to_id
            .get(left)
            .copied()
            .expect("left node should exist");
        let right_id = self
            .node_to_id
            .get(right)
            .copied()
            .expect("right node should exist");
        self.insert_edge_ids(left_id, right_id);
    }

    pub fn add_nodes(&mut self, nodes: Vec<String>) {
        for node in nodes {
            self.add_node(&node);
        }
    }

    pub fn add_edges(&mut self, edges: Vec<(String, String)>) {
        for (left, right) in edges {
            self.add_edge(&left, &right);
        }
    }

    pub fn has_edge(&self, left: &str, right: &str) -> bool {
        let Some(left_id) = self.node_to_id.get(left).copied() else {
            return false;
        };
        let Some(right_id) = self.node_to_id.get(right).copied() else {
            return false;
        };
        self.has_edge_ids(left_id, right_id)
    }

    pub fn remove_edge(&mut self, left: &str, right: &str) {
        let Some(left_id) = self.node_to_id.get(left).copied() else {
            return;
        };
        let Some(right_id) = self.node_to_id.get(right).copied() else {
            return;
        };
        self.remove_edge_ids(left_id, right_id);
    }

    pub fn remove_edges(&mut self, edges: Vec<(String, String)>) {
        for (left, right) in edges {
            self.remove_edge(&left, &right);
        }
    }

    pub fn remove_node(&mut self, node: &str) {
        let Some(node_id) = self.node_to_id.remove(node) else {
            return;
        };
        for neighbor in std::mem::take(&mut self.succ[node_id]) {
            remove_ordered_neighbor(&mut self.pred[neighbor], node_id);
            if !self.directed {
                remove_ordered_neighbor(&mut self.succ[neighbor], node_id);
            }
        }
        for neighbor in std::mem::take(&mut self.pred[node_id]) {
            remove_ordered_neighbor(&mut self.succ[neighbor], node_id);
            if !self.directed {
                remove_ordered_neighbor(&mut self.pred[neighbor], node_id);
            }
        }

        self.node_order.retain(|existing| *existing != node_id);
    }

    pub fn remove_nodes(&mut self, nodes: Vec<String>) {
        let removed = nodes
            .into_iter()
            .filter_map(|node| self.node_to_id.get(node.as_str()).copied())
            .collect::<HashSet<_>>();
        if removed.is_empty() {
            return;
        }
        if removed.len() <= 8 || removed.len() * 8 < self.node_order.len() {
            let names = removed
                .iter()
                .map(|id| self.id_to_node[*id].to_string())
                .collect::<Vec<_>>();
            for name in names {
                self.remove_node(&name);
            }
            return;
        }
        for node_id in &removed {
            self.node_to_id.remove(&self.id_to_node[*node_id]);
            self.succ[*node_id].clear();
            self.pred[*node_id].clear();
        }
        self.node_order.retain(|node_id| !removed.contains(node_id));
        for node_id in &self.node_order {
            self.succ[*node_id].retain(|neighbor| !removed.contains(neighbor));
            self.pred[*node_id].retain(|neighbor| !removed.contains(neighbor));
        }
    }

    pub fn nodes(&self) -> Vec<String> {
        self.node_order
            .iter()
            .map(|node_id| self.id_to_node[*node_id].to_string())
            .collect()
    }

    pub fn edges(&self) -> Vec<(String, String)> {
        let mut edges = Vec::with_capacity(
            self.node_order
                .iter()
                .map(|node_id| self.succ[*node_id].len())
                .sum(),
        );
        let mut seen = HashSet::default();
        for left_id in &self.node_order {
            for right_id in &self.succ[*left_id] {
                if self.directed || seen.insert(canonical_id_edge(*left_id, *right_id)) {
                    edges.push((
                        self.id_to_node[*left_id].to_string(),
                        self.id_to_node[*right_id].to_string(),
                    ));
                }
            }
        }
        edges
    }

    pub fn neighbors(&self, node: &str) -> Vec<String> {
        self.neighbor_names(self.node_to_id.get(node).copied(), false)
    }

    pub fn predecessors(&self, node: &str) -> Vec<String> {
        self.neighbor_names(self.node_to_id.get(node).copied(), true)
    }

    pub fn successors(&self, node: &str) -> Vec<String> {
        self.neighbors(node)
    }

    pub fn all_neighbors(&self, node: &str) -> Vec<String> {
        let Some(node_id) = self.node_to_id.get(node).copied() else {
            return Vec::new();
        };
        let mut seen = HashSet::default();
        let mut output = Vec::new();
        for neighbor in &self.pred[node_id] {
            if seen.insert(*neighbor) {
                output.push(self.id_to_node[*neighbor].to_string());
            }
        }
        for neighbor in &self.succ[node_id] {
            if seen.insert(*neighbor) {
                output.push(self.id_to_node[*neighbor].to_string());
            }
        }
        output
    }

    pub fn in_degree(&self, node: &str) -> usize {
        self.node_to_id
            .get(node)
            .map(|node_id| self.pred[*node_id].len())
            .unwrap_or(0)
    }

    pub fn out_degree(&self, node: &str) -> usize {
        self.node_to_id
            .get(node)
            .map(|node_id| self.succ[*node_id].len())
            .unwrap_or(0)
    }

    pub fn clone_graph(&self) -> Self {
        self.clone()
    }

    pub fn induced_subgraph(&self, nodes: Vec<String>) -> Self {
        let keep = nodes
            .into_iter()
            .filter_map(|node| self.node_to_id.get(node.as_str()).copied())
            .collect::<HashSet<_>>();
        let ordered_keep = self
            .node_order
            .iter()
            .copied()
            .filter(|node_id| keep.contains(node_id))
            .collect::<Vec<_>>();
        let mut graph = Self::new(self.directed);
        let mut id_map = HashMap::default();
        for old_id in &ordered_keep {
            id_map.insert(*old_id, graph.push_node(self.id_to_node[*old_id].clone()));
        }
        for old_id in &ordered_keep {
            let new_id = id_map[old_id];
            graph.succ[new_id] = self.succ[*old_id]
                .iter()
                .filter_map(|neighbor| id_map.get(neighbor).copied())
                .collect();
            graph.pred[new_id] = self.pred[*old_id]
                .iter()
                .filter_map(|neighbor| id_map.get(neighbor).copied())
                .collect();
        }
        graph
    }

    pub fn to_undirected_graph(&self) -> Self {
        if !self.directed {
            return self.clone();
        }
        let mut graph = Self::new(false);
        let mut id_map = HashMap::default();
        for node_id in &self.node_order {
            id_map.insert(*node_id, graph.push_node(self.id_to_node[*node_id].clone()));
        }
        for left_id in &self.node_order {
            let new_left = id_map[left_id];
            for right_id in &self.succ[*left_id] {
                let new_right = id_map[right_id];
                graph.insert_edge_ids(new_left, new_right);
            }
        }
        graph
    }

    pub fn connected_components(&self) -> Vec<Vec<String>> {
        let mut seen = vec![false; self.id_to_node.len()];
        let mut components = Vec::new();

        for node_id in &self.node_order {
            if seen[*node_id] {
                continue;
            }
            let mut queue = VecDeque::from([*node_id]);
            let mut component = Vec::new();
            seen[*node_id] = true;
            while let Some(current) = queue.pop_front() {
                component.push(self.id_to_node[current].to_string());
                for neighbor in &self.pred[current] {
                    if !seen[*neighbor] {
                        seen[*neighbor] = true;
                        queue.push_back(*neighbor);
                    }
                }
                for neighbor in &self.succ[current] {
                    if !seen[*neighbor] {
                        seen[*neighbor] = true;
                        queue.push_back(*neighbor);
                    }
                }
            }
            components.push(component);
        }
        components
    }

    /// The weakly-connected component of each node, numbered by first node.
    pub fn component_ids(&self) -> Vec<(&str, usize)> {
        let labels = self.component_labels();
        self.node_order
            .iter()
            .map(|node| (&*self.id_to_node[*node], labels[*node]))
            .collect()
    }

    fn component_labels(&self) -> Vec<usize> {
        const UNSEEN: usize = usize::MAX;
        let mut labels = vec![UNSEEN; self.id_to_node.len()];
        let mut stack = Vec::new();
        let mut count = 0;
        for node in &self.node_order {
            if labels[*node] != UNSEEN {
                continue;
            }
            labels[*node] = count;
            stack.push(*node);
            while let Some(current) = stack.pop() {
                for neighbor in self.pred[current].iter().chain(&self.succ[current]) {
                    if labels[*neighbor] == UNSEEN {
                        labels[*neighbor] = count;
                        stack.push(*neighbor);
                    }
                }
            }
            count += 1;
        }
        labels
    }

    /// Drop each derivation's edges to the nodes `reads` gives it, then
    /// restore them where its inputs sit in one component. `self` is the
    /// undirected connectivity copy of `reads`; see
    /// `_detach_bridging_derivations` (python) for what the arguments hold.
    pub fn detach_derivations(
        &mut self,
        reads: &GraphCore,
        derivations: &[ComputedNode],
        readable: &[String],
        relations: &[(String, String)],
    ) {
        // `reads` node -> its node here, where an input can be read from it
        let mut inputs_here: Vec<Option<NodeId>> = vec![None; reads.id_to_node.len()];
        for name in readable {
            if let Some(&source) = reads.node_to_id.get(name.as_str()) {
                inputs_here[source] = self.node_to_id.get(name.as_str()).copied();
            }
        }
        let relations: HashSet<(NodeId, NodeId)> = relations
            .iter()
            .filter_map(|(left, right)| {
                Some((
                    *reads.node_to_id.get(left.as_str())?,
                    *reads.node_to_id.get(right.as_str())?,
                ))
            })
            .collect();
        let mut severed: HashSet<(NodeId, NodeId)> = HashSet::default();
        let mut detached: Vec<(NodeId, Vec<NodeId>)> = Vec::new();
        for derivation in derivations {
            let (Some(&node), Some(&read_node)) = (
                self.node_to_id.get(derivation.node.as_str()),
                reads.node_to_id.get(derivation.node.as_str()),
            ) else {
                continue;
            };
            severed.extend(
                derivation
                    .unrelated
                    .iter()
                    .filter_map(|source| Some((node, *self.node_to_id.get(source.as_str())?))),
            );
            let inputs: Vec<NodeId> = reads.pred[read_node]
                .iter()
                .filter(|source| {
                    !relations.contains(&(**source, read_node))
                        && !derivation.skipped.iter().any(|s| **s == *reads.id_to_node[**source])
                })
                .filter_map(|source| inputs_here[*source])
                .filter(|&input| {
                    !severed.contains(&(node, input))
                        && !severed.contains(&(input, node))
                        && self.has_edge_ids(node, input)
                })
                .collect();
            if !inputs.is_empty() {
                severed.extend(inputs.iter().map(|input| (node, *input)));
                detached.push((node, inputs));
            }
        }
        for (node, input) in severed {
            self.remove_edge_ids(node, input);
        }
        self.restore_unbridged(detached);
    }

    fn restore_unbridged(&mut self, mut detached: Vec<(NodeId, Vec<NodeId>)>) {
        let labels = self.component_labels();
        let mut components = IndexDisjointSet::new(self.id_to_node.len());
        loop {
            let before = detached.len();
            detached.retain(|(node, inputs)| {
                let root = components.find(labels[inputs[0]]);
                if inputs.iter().any(|input| components.find(labels[*input]) != root) {
                    return true;
                }
                components.union(labels[*node], root);
                for input in inputs {
                    self.insert_edge_ids(*node, *input);
                }
                false
            });
            if detached.len() == before {
                return;
            }
        }
    }

    pub fn is_weakly_connected(&self) -> bool {
        let node_count = self.node_order.len();
        if node_count <= 1 {
            return true;
        }
        self.connected_components().len() == 1
    }

    pub fn topological_sort(&self) -> Result<Vec<String>, String> {
        let mut indegree = vec![0usize; self.id_to_node.len()];
        for node_id in &self.node_order {
            indegree[*node_id] = self.pred[*node_id].len();
        }

        let mut ready = VecDeque::new();
        for node_id in &self.node_order {
            if indegree[*node_id] == 0 {
                ready.push_back(*node_id);
            }
        }

        let mut output = Vec::new();
        while let Some(node_id) = ready.pop_front() {
            output.push(self.id_to_node[node_id].to_string());
            for neighbor in &self.succ[node_id] {
                indegree[*neighbor] -= 1;
                if indegree[*neighbor] == 0 {
                    ready.push_back(*neighbor);
                }
            }
        }

        if output.len() != self.node_order.len() {
            return Err("Graph contains a cycle".to_string());
        }
        Ok(output)
    }

    /// Tarjan's strongly connected components, sinks first: each component
    /// follows every component it reaches.
    pub fn strongly_connected_components(&self) -> Vec<Vec<String>> {
        let unvisited = usize::MAX;
        let mut index = vec![unvisited; self.id_to_node.len()];
        let mut low = vec![0usize; self.id_to_node.len()];
        let mut on_stack = vec![false; self.id_to_node.len()];
        let mut stack: Vec<NodeId> = Vec::new();
        let mut next = 0usize;
        let mut output = Vec::new();
        for &root in &self.node_order {
            if index[root] != unvisited {
                continue;
            }
            index[root] = next;
            low[root] = next;
            next += 1;
            stack.push(root);
            on_stack[root] = true;
            let mut work: Vec<(NodeId, usize)> = vec![(root, 0)];
            while let Some(&(node, child)) = work.last() {
                if let Some(&succ) = self.succ[node].get(child) {
                    if let Some(top) = work.last_mut() {
                        top.1 += 1;
                    }
                    if index[succ] == unvisited {
                        index[succ] = next;
                        low[succ] = next;
                        next += 1;
                        stack.push(succ);
                        on_stack[succ] = true;
                        work.push((succ, 0));
                    } else if on_stack[succ] {
                        low[node] = low[node].min(index[succ]);
                    }
                    continue;
                }
                work.pop();
                if let Some(&(parent, _)) = work.last() {
                    low[parent] = low[parent].min(low[node]);
                }
                if low[node] == index[node] {
                    let mut component = Vec::new();
                    while let Some(member) = stack.pop() {
                        on_stack[member] = false;
                        component.push(self.id_to_node[member].to_string());
                        if member == node {
                            break;
                        }
                    }
                    output.push(component);
                }
            }
        }
        output
    }

    pub fn shortest_path(&self, source: &str, target: &str) -> Option<Vec<String>> {
        let source_id = self.node_to_id.get(source).copied()?;
        let target_id = self.node_to_id.get(target).copied()?;
        if source_id == target_id {
            return Some(vec![source.to_string()]);
        }

        let mut queue = VecDeque::from([source_id]);
        let mut visited = vec![false; self.id_to_node.len()];
        let mut previous = vec![None; self.id_to_node.len()];
        visited[source_id] = true;

        while let Some(current) = queue.pop_front() {
            for neighbor in &self.succ[current] {
                if visited[*neighbor] {
                    continue;
                }
                visited[*neighbor] = true;
                previous[*neighbor] = Some(current);
                if *neighbor == target_id {
                    return Some(self.reconstruct_id_path(&previous, source_id, target_id));
                }
                queue.push_back(*neighbor);
            }
        }

        None
    }

    pub fn shortest_path_length(&self, source: &str, target: &str) -> Option<usize> {
        self.shortest_path(source, target)
            .map(|path| path.len().saturating_sub(1))
    }

    pub fn ego_graph_nodes(&self, center: &str, radius: usize) -> Vec<String> {
        let Some(center_id) = self.node_to_id.get(center).copied() else {
            return Vec::new();
        };

        let mut queue = VecDeque::from([(center_id, 0usize)]);
        let mut visited = vec![false; self.id_to_node.len()];
        visited[center_id] = true;

        while let Some((current, depth)) = queue.pop_front() {
            if depth >= radius {
                continue;
            }
            for neighbor in &self.succ[current] {
                if !visited[*neighbor] {
                    visited[*neighbor] = true;
                    queue.push_back((*neighbor, depth + 1));
                }
            }
        }

        self.node_order
            .iter()
            .filter(|node_id| visited[**node_id])
            .map(|node_id| self.id_to_node[*node_id].to_string())
            .collect()
    }

    pub fn multi_source_dijkstra_path(
        &self,
        sources: Vec<String>,
        weights: Vec<(String, String, f64)>,
    ) -> Result<Vec<(String, Vec<String>)>, String> {
        let source_ids = dedupe_preserve_order(
            sources
                .into_iter()
                .map(|source| {
                    self.node_to_id
                        .get(source.as_str())
                        .copied()
                        .ok_or_else(|| format!("Node not found: {source}"))
                })
                .collect::<Result<Vec<_>, _>>()?,
        );
        if source_ids.is_empty() {
            return Ok(Vec::new());
        }

        let weighted_neighbors = self.build_weighted_neighbors(weights)?;
        let ranks = self.lex_ranks();
        let mut heap = BinaryHeap::new();
        let mut distances = vec![f64::INFINITY; self.id_to_node.len()];
        let mut paths: Vec<Option<Vec<NodeId>>> = vec![None; self.id_to_node.len()];

        for source_id in &source_ids {
            distances[*source_id] = 0.0;
            paths[*source_id] = Some(vec![*source_id]);
            heap.push(IndexState {
                cost: 0.0,
                node: *source_id,
            });
        }

        while let Some(IndexState { cost, node }) = heap.pop() {
            if cost > distances[node] + FLOAT_TOLERANCE {
                continue;
            }
            let Some(current_path) = paths[node].clone() else {
                continue;
            };

            for (neighbor, weight) in &weighted_neighbors[node] {
                let next_cost = cost + *weight;
                let mut next_path = current_path.clone();
                next_path.push(*neighbor);

                let should_update = if next_cost + FLOAT_TOLERANCE < distances[*neighbor] {
                    true
                } else if (next_cost - distances[*neighbor]).abs() <= FLOAT_TOLERANCE {
                    match &paths[*neighbor] {
                        None => true,
                        Some(existing_path) => path_less(&next_path, existing_path, &ranks),
                    }
                } else {
                    false
                };

                if should_update {
                    distances[*neighbor] = next_cost;
                    paths[*neighbor] = Some(next_path);
                    heap.push(IndexState {
                        cost: next_cost,
                        node: *neighbor,
                    });
                }
            }
        }

        let mut output = Vec::new();
        for node_id in &self.node_order {
            let Some(path) = &paths[*node_id] else {
                continue;
            };
            output.push((
                self.id_to_node[*node_id].to_string(),
                path.iter()
                    .map(|path_id| self.id_to_node[*path_id].to_string())
                    .collect(),
            ));
        }
        Ok(output)
    }

    pub fn steiner_tree_nodes(
        &self,
        terminals: Vec<String>,
        weights: Vec<(String, String, f64)>,
    ) -> Result<Vec<String>, String> {
        let terminal_ids = dedupe_preserve_order(
            terminals
                .into_iter()
                .map(|terminal| {
                    self.node_to_id
                        .get(terminal.as_str())
                        .copied()
                        .ok_or_else(|| format!("Node not found: {terminal}"))
                })
                .collect::<Result<Vec<_>, _>>()?,
        );
        if terminal_ids.is_empty() {
            return Ok(Vec::new());
        }
        if terminal_ids.len() == 1 {
            return Ok(vec![self.id_to_node[terminal_ids[0]].to_string()]);
        }

        let weighted_neighbors = self.build_weighted_neighbors(weights)?;
        let ranks = self.lex_ranks();
        let mut metric_edges: Vec<(f64, NodeId, NodeId, Vec<NodeId>)> = Vec::new();

        for index in 0..terminal_ids.len() {
            let left = terminal_ids[index];
            let targets = &terminal_ids[index + 1..];
            let shortest_paths = self.weighted_shortest_paths_to_target_indices(
                left,
                targets,
                &weighted_neighbors,
                &ranks,
            );
            for right in targets {
                let Some((distance, path)) = shortest_paths.get(right) else {
                    return Err(format!(
                        "No path between {} and {}",
                        self.id_to_node[left], self.id_to_node[*right]
                    ));
                };
                metric_edges.push((*distance, left, *right, path.clone()));
            }
        }

        metric_edges.sort_by(|left, right| {
            left.0
                .total_cmp(&right.0)
                .then_with(|| ranks[left.1].cmp(&ranks[right.1]))
                .then_with(|| ranks[left.2].cmp(&ranks[right.2]))
        });

        let mut metric_dsu = IndexDisjointSet::new(self.id_to_node.len());
        let mut expanded_nodes = terminal_ids.iter().copied().collect::<HashSet<_>>();
        for (_distance, left, right, path) in metric_edges {
            if metric_dsu.union(left, right) {
                expanded_nodes.extend(path);
            }
        }

        Ok(self.finalize_steiner_tree(
            terminal_ids,
            expanded_nodes,
            &weighted_neighbors,
        ))
    }

    fn insert_edge_ids(&mut self, left_id: NodeId, right_id: NodeId) {
        if self.has_edge_ids(left_id, right_id) {
            return;
        }
        self.succ[left_id].push(right_id);
        self.pred[right_id].push(left_id);
        if !self.directed && left_id != right_id {
            self.succ[right_id].push(left_id);
            self.pred[left_id].push(right_id);
        }
    }

    fn remove_edge_ids(&mut self, left_id: NodeId, right_id: NodeId) {
        if !self.has_edge_ids(left_id, right_id) {
            return;
        }
        remove_ordered_neighbor(&mut self.succ[left_id], right_id);
        remove_ordered_neighbor(&mut self.pred[right_id], left_id);
        if !self.directed {
            remove_ordered_neighbor(&mut self.succ[right_id], left_id);
            remove_ordered_neighbor(&mut self.pred[left_id], right_id);
        }
    }

    fn neighbor_names(&self, node_id: Option<NodeId>, reverse: bool) -> Vec<String> {
        let Some(node_id) = node_id else {
            return Vec::new();
        };
        let neighbors = if reverse {
            &self.pred[node_id]
        } else {
            &self.succ[node_id]
        };
        neighbors
            .iter()
            .map(|neighbor| self.id_to_node[*neighbor].to_string())
            .collect()
    }

    fn reconstruct_id_path(
        &self,
        previous: &[Option<NodeId>],
        source: NodeId,
        target: NodeId,
    ) -> Vec<String> {
        let mut path = vec![self.id_to_node[target].to_string()];
        let mut current = target;
        while current != source {
            let Some(parent) = previous[current] else {
                break;
            };
            current = parent;
            path.push(self.id_to_node[current].to_string());
        }
        path.reverse();
        path
    }

    fn lex_ranks(&self) -> Vec<usize> {
        let mut ranked = self.node_order.clone();
        ranked.sort_by(|left, right| self.id_to_node[*left].cmp(&self.id_to_node[*right]));
        let mut ranks = vec![usize::MAX; self.id_to_node.len()];
        for (rank, node_id) in ranked.into_iter().enumerate() {
            ranks[node_id] = rank;
        }
        ranks
    }

    fn build_weighted_neighbors(
        &self,
        weights: Vec<(String, String, f64)>,
    ) -> Result<Vec<Vec<(NodeId, f64)>>, String> {
        let mut overrides =
            HashMap::with_capacity_and_hasher(
                weights.len() * if self.directed { 1 } else { 2 },
                Default::default(),
            );
        for (left, right, weight) in weights {
            let Some(left_id) = self.node_to_id.get(left.as_str()).copied() else {
                return Err(format!("Node not found: {left}"));
            };
            let Some(right_id) = self.node_to_id.get(right.as_str()).copied() else {
                return Err(format!("Node not found: {right}"));
            };
            overrides.insert((left_id, right_id), weight);
            if !self.directed {
                overrides.insert((right_id, left_id), weight);
            }
        }

        let mut weighted_neighbors = vec![Vec::<(NodeId, f64)>::new(); self.id_to_node.len()];
        for node_id in &self.node_order {
            let mut neighbors = Vec::with_capacity(self.succ[*node_id].len());
            for neighbor in &self.succ[*node_id] {
                neighbors.push((
                    *neighbor,
                    overrides
                        .get(&(*node_id, *neighbor))
                        .copied()
                        .unwrap_or(1.0),
                ));
            }
            weighted_neighbors[*node_id] = neighbors;
        }
        Ok(weighted_neighbors)
    }

    fn finalize_steiner_tree(
        &self,
        terminals: Vec<NodeId>,
        expanded_nodes: HashSet<NodeId>,
        weighted_neighbors: &[Vec<(NodeId, f64)>],
    ) -> Vec<String> {
        let ordered_expanded_nodes = self
            .node_order
            .iter()
            .copied()
            .filter(|node_id| expanded_nodes.contains(node_id))
            .collect::<Vec<_>>();
        let mut position = vec![usize::MAX; self.id_to_node.len()];
        for (index, node_id) in ordered_expanded_nodes.iter().enumerate() {
            position[*node_id] = index;
        }

        let mut original_edges = Vec::new();
        let mut seen_edges = HashSet::default();
        for left_id in &ordered_expanded_nodes {
            for (right_id, weight) in &weighted_neighbors[*left_id] {
                if position[*right_id] == usize::MAX {
                    continue;
                }
                if self.directed || seen_edges.insert(canonical_id_edge(*left_id, *right_id)) {
                    original_edges.push((*weight, *left_id, *right_id));
                }
            }
        }
        let ranks = self.lex_ranks();
        original_edges.sort_by(|left, right| {
            left.0
                .total_cmp(&right.0)
                .then_with(|| ranks[left.1].cmp(&ranks[right.1]))
                .then_with(|| ranks[left.2].cmp(&ranks[right.2]))
        });

        let mut tree = vec![HashSet::<NodeId>::default(); self.id_to_node.len()];
        let mut induced_dsu = IndexDisjointSet::new(self.id_to_node.len());
        for (_weight, left, right) in original_edges {
            if induced_dsu.union(left, right) {
                tree[left].insert(right);
                tree[right].insert(left);
            }
        }

        let terminals_set = terminals.into_iter().collect::<HashSet<_>>();
        let mut removable = ordered_expanded_nodes
            .iter()
            .filter_map(|node_id| {
                if !terminals_set.contains(node_id) && tree[*node_id].len() <= 1 {
                    Some(*node_id)
                } else {
                    None
                }
            })
            .collect::<VecDeque<_>>();
        let mut removed = vec![false; self.id_to_node.len()];
        while let Some(node_id) = removable.pop_front() {
            if removed[node_id] || terminals_set.contains(&node_id) || tree[node_id].len() > 1 {
                continue;
            }
            removed[node_id] = true;
            let neighbors = std::mem::take(&mut tree[node_id]);
            for neighbor in neighbors {
                if tree[neighbor].remove(&node_id)
                    && !terminals_set.contains(&neighbor)
                    && tree[neighbor].len() <= 1
                {
                    removable.push_back(neighbor);
                }
            }
        }

        self.node_order
            .iter()
            .filter(|node_id| {
                expanded_nodes.contains(node_id)
                    && !removed[**node_id]
                    && (!tree[**node_id].is_empty() || terminals_set.contains(node_id))
            })
            .map(|node_id| self.id_to_node[*node_id].to_string())
            .collect()
    }

    fn weighted_shortest_paths_to_target_indices(
        &self,
        source: NodeId,
        targets: &[NodeId],
        weighted_neighbors: &[Vec<(NodeId, f64)>],
        ranks: &[usize],
    ) -> HashMap<NodeId, (f64, Vec<NodeId>)> {
        if targets.is_empty() {
            return HashMap::default();
        }
        let mut remaining = targets.iter().copied().collect::<HashSet<_>>();
        let mut heap = BinaryHeap::new();
        let mut distances = vec![f64::INFINITY; self.id_to_node.len()];
        let mut paths: Vec<Option<Vec<NodeId>>> = vec![None; self.id_to_node.len()];

        distances[source] = 0.0;
        paths[source] = Some(vec![source]);
        heap.push(IndexState {
            cost: 0.0,
            node: source,
        });

        while let Some(IndexState { cost, node }) = heap.pop() {
            if cost > distances[node] + FLOAT_TOLERANCE {
                continue;
            }
            remaining.remove(&node);
            if remaining.is_empty() {
                break;
            }
            let Some(current_path) = paths[node].clone() else {
                continue;
            };
            for (neighbor, weight) in &weighted_neighbors[node] {
                let next_cost = cost + *weight;
                let mut next_path = current_path.clone();
                next_path.push(*neighbor);
                let should_update = if next_cost + FLOAT_TOLERANCE < distances[*neighbor] {
                    true
                } else if (next_cost - distances[*neighbor]).abs() <= FLOAT_TOLERANCE {
                    match &paths[*neighbor] {
                        None => true,
                        Some(existing_path) => path_less(&next_path, existing_path, ranks),
                    }
                } else {
                    false
                };
                if should_update {
                    distances[*neighbor] = next_cost;
                    paths[*neighbor] = Some(next_path);
                    heap.push(IndexState {
                        cost: next_cost,
                        node: *neighbor,
                    });
                }
            }
        }

        targets
            .iter()
            .filter_map(|target| {
                let path = paths[*target].clone()?;
                Some((*target, (distances[*target], path)))
            })
            .collect()
    }
}

struct IndexDisjointSet {
    parent: Vec<NodeId>,
    rank: Vec<usize>,
}

impl IndexDisjointSet {
    fn new(size: usize) -> Self {
        Self {
            parent: (0..size).collect(),
            rank: vec![0; size],
        }
    }

    fn find(&mut self, node: NodeId) -> NodeId {
        if self.parent[node] != node {
            let root = self.find(self.parent[node]);
            self.parent[node] = root;
        }
        self.parent[node]
    }

    fn union(&mut self, left: NodeId, right: NodeId) -> bool {
        let left_root = self.find(left);
        let right_root = self.find(right);
        if left_root == right_root {
            return false;
        }
        let left_rank = self.rank[left_root];
        let right_rank = self.rank[right_root];
        if left_rank < right_rank {
            self.parent[left_root] = right_root;
        } else if left_rank > right_rank {
            self.parent[right_root] = left_root;
        } else {
            self.parent[right_root] = left_root;
            self.rank[left_root] += 1;
        }
        true
    }
}

fn dedupe_preserve_order<T: Eq + std::hash::Hash + Copy>(values: Vec<T>) -> Vec<T> {
    let mut seen = HashSet::default();
    let mut output = Vec::new();
    for value in values {
        if seen.insert(value) {
            output.push(value);
        }
    }
    output
}

fn canonical_id_edge(left: NodeId, right: NodeId) -> (NodeId, NodeId) {
    if left <= right {
        (left, right)
    } else {
        (right, left)
    }
}

fn remove_ordered_neighbor(order: &mut Vec<NodeId>, neighbor: NodeId) {
    order.retain(|entry| *entry != neighbor);
}

fn path_less(left: &[NodeId], right: &[NodeId], ranks: &[usize]) -> bool {
    for (left_node, right_node) in left.iter().zip(right.iter()) {
        match ranks[*left_node].cmp(&ranks[*right_node]) {
            Ordering::Less => return true,
            Ordering::Greater => return false,
            Ordering::Equal => {}
        }
    }
    left.len() < right.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn derivation(node: &str) -> ComputedNode {
        ComputedNode { node: node.to_string(), skipped: Vec::new(), unrelated: Vec::new() }
    }

    /// `x -> xs`, `y -> ys`, and `both` read off `xs` and `ys`.
    fn reads(relate: bool) -> GraphCore {
        let mut graph = GraphCore::new(true);
        for (left, right) in [("x", "xs"), ("y", "ys"), ("xs", "both"), ("ys", "both")] {
            graph.add_edge(left, right);
        }
        if relate {
            graph.add_edge("x", "y");
        }
        graph
    }

    fn detached(reads: &GraphCore, derivations: &[ComputedNode]) -> GraphCore {
        let mut graph = reads.to_undirected_graph();
        graph.detach_derivations(reads, derivations, &reads.nodes(), &[]);
        graph
    }

    #[test]
    fn a_bridge_over_two_components_stays_loose() {
        let graph = detached(&reads(false), &["xs", "ys", "both"].map(derivation));
        assert_eq!(graph.connected_components().len(), 3);
        assert!(!graph.has_edge("both", "xs"));
    }

    #[test]
    fn a_chain_over_one_component_reattaches() {
        let graph = detached(&reads(true), &["both", "xs", "ys"].map(derivation));
        assert_eq!(graph.connected_components().len(), 1);
    }

    #[test]
    fn an_unrelated_input_is_severed_for_good() {
        let mut both = derivation("both");
        both.skipped = vec!["ys".to_string()];
        both.unrelated = both.skipped.clone();
        let graph = detached(&reads(false), &[both]);
        assert!(graph.has_edge("both", "xs") && !graph.has_edge("both", "ys"));
    }

    #[test]
    fn component_ids_follow_node_order() {
        let mut graph = GraphCore::new(false);
        graph.add_nodes(vec!["a".to_string(), "b".to_string()]);
        graph.add_edge("c", "a");
        assert_eq!(graph.component_ids(), [("a", 0), ("b", 1), ("c", 0)]);
    }
}
