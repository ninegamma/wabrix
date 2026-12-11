use core::fmt::Display;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeInstanceId {
    /// The numeric index used for ultra-fast DAG array routing
    pub index: u32,

    // --- The Structural Identity ---
    /// Position of this pipeline *instance* within its owning pipeline's `workers`
    /// list. Because it is scoped by the (globally unique) `pipeline` name, a pair
    /// `(pipeline, instance_index)` uniquely identifies one runner — and because the
    /// worker/core is derivable as `workers[instance_index]`, the worker does not need
    /// to appear in an address pattern.
    pub instance_index: u32,
    pub worker_id: u32,
    pub pipeline: String,
    pub node_name: String,
    pub node_type: String,
}

impl NodeInstanceId {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        index: u32,
        instance_index: u32,
        worker_id: u32,
        pipeline: String,
        node_name: String,
        node_type: String,
    ) -> Self {
        Self {
            index,
            instance_index,
            worker_id,
            pipeline,
            node_name,
            node_type,
        }
    }

    /// Evaluates a target pattern with the canonical grammar:
    ///
    ///   {pipeline}/{instance_index}[/node_name][/node_type]
    ///
    /// - `{pipeline}` selects one pipeline (globally unique name). Required.
    /// - `{instance_index}` selects which instance of that pipeline, i.e. its
    ///   position in the pipeline's `workers` list. May be a number or `*`.
    ///   The worker/core is implied by this index, so no worker segment exists.
    /// - Missing trailing segments are implicitly treated as wildcards, and either
    ///   node segment may itself be `*`. A pattern with only the pipeline and
    ///   instance-index addresses every node in that runner (i.e. the whole
    ///   pipeline); runner-level routing treats such patterns specially.
    ///
    /// The bare glob `"*"` or an empty string remain a global broadcast to all nodes.
    pub fn matches_pattern(&self, pattern: &str) -> bool {
        // Global Broadcast
        if pattern == "*" || pattern.is_empty() {
            return true;
        }

        let parts: Vec<&str> = pattern.split('/').collect();

        // The canonical grammar requires at least the pipeline and instance index;
        // only node segments are optional. A bare pipeline name is not a valid address.
        if parts.len() < 2 {
            return false;
        }

        // 1. Match Pipeline (required)
        if let Some(p_pat) = parts.first().copied() {
            if p_pat != "*" && p_pat != self.pipeline.as_str() {
                return false;
            }
        }

        // 2. Match Instance Index (addresses which worker-array slot this is).
        //    A numeric segment must equal our instance_index; `*` matches any.
        if let Some(i_pat) = parts.get(1).copied() {
            if i_pat != "*"
                && !i_pat.eq_ignore_ascii_case(self.instance_index.to_string().as_str())
            {
                return false;
            }
        }

        // 3. Match Node Name (optional)
        if let Some(&n_pat) = parts.get(2) {
            if n_pat != "*" && n_pat != self.node_name {
                return false;
            }
        }

        // 4. Match Node Type
        if let Some(&t_pat) = parts.get(3) {
            if t_pat != "*" && t_pat != self.node_type {
                return false;
            }
        }

        true // All provided segments matched!
    }
}

// Keep your existing conversions for DAG routing
impl From<NodeInstanceId> for u32 {
    fn from(node_id: NodeInstanceId) -> Self {
        node_id.index
    }
}
impl From<&NodeInstanceId> for u32 {
    fn from(node_id: &NodeInstanceId) -> Self {
        node_id.index
    }
}
impl From<NodeInstanceId> for usize {
    fn from(node_id: NodeInstanceId) -> Self {
        node_id.index as usize
    }
}
impl From<&NodeInstanceId> for usize {
    fn from(node_id: &NodeInstanceId) -> Self {
        node_id.index as usize
    }
}
impl TryFrom<NodeInstanceId> for u16 {
    type Error = std::num::TryFromIntError;
    fn try_from(node_id: NodeInstanceId) -> Result<Self, Self::Error> {
        u16::try_from(node_id.index)
    }
}

#[cfg(test)]
mod tests {
    use super::NodeInstanceId;

    fn identity(instance_index: u32, node_name: &str, node_type: &str) -> NodeInstanceId {
        NodeInstanceId::new(
            0,
            instance_index,
            1, // worker_id (not used for matching)
            "pipeline_a".into(),
            node_name.into(),
            node_type.into(),
        )
    }

    #[test]
    fn global_broadcast_matches_anything() {
        let id = identity(2, "wasm", "WasmEngine");
        assert!(id.matches_pattern("*"));
        assert!(id.matches_pattern(""));
    }

    #[test]
    fn pipeline_and_instance_index_select_one_runner() {
        // Both instances of the same pipeline.
        let inst0 = identity(0, "wasm", "WasmEngine");
        let inst1 = identity(1, "wasm", "WasmEngine");

        assert!(inst0.matches_pattern("pipeline_a/0"));
        assert!(!inst0.matches_pattern("pipeline_a/1"));
        assert!(inst1.matches_pattern("pipeline_a/1"));

        // Wildcard index matches any instance of that pipeline.
        assert!(inst0.matches_pattern("pipeline_a/*"));
        assert!(inst1.matches_pattern("pipeline_a/*"));

        // Different pipeline name does not match.
        assert!(!inst0.matches_pattern("other_pipe/0"));
    }

    #[test]
    fn node_segments_further_narrow_matching() {
        let id = identity(3, "wasm_node", "WasmEngine");

        // Name matches; type wildcarded.
        assert!(id.matches_pattern("pipeline_a/3/wasm_node"));
        assert!(id.matches_pattern("pipeline_a/3/wasm_node/*"));

        // Wrong node name does not match.
        assert!(!id.matches_pattern("pipeline_a/3/rx_node"));
        // Wrong node type does not match.
        assert!(!id.matches_pattern("pipeline_a/3/wasm_node/TcpNode"));
    }

    #[test]
    fn missing_trailing_segments_are_wildcards() {
        let id = identity(0, "rx", "BatchRxNode");
        // Only pipeline + instance given -> matches the whole runner (any node).
        assert!(id.matches_pattern("pipeline_a/0"));
        // A bare pipeline name without an index is not a valid address.
        assert!(!id.matches_pattern("pipeline_a"));
    }
}

// Make the logs look beautiful and fully qualified
impl Display for NodeInstanceId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> std::fmt::Result {
        let output = format!(
            "w{}/{}/{} [{}]",
            self.worker_id, self.pipeline, self.node_name, self.node_type
        );
        f.pad(&output)
    }
}
