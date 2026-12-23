pub(crate) use crate::nodes::{BatchRxNode, BatchTxNode, DropNode, FastParserNode};
use crate::toml_parser::{PipelineInstance, PipelineLifecycle};
use arc_swap::ArcSwap;
use core_affinity::CoreId;
use crossbeam_utils::CachePadded;
use log::{debug, info, warn};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::config::hot_config::{HotNodeData, HotPipelineConfig, NodeDynamicState};
use crate::generator_node::{compute_min_interbatch_gap, GenState, GeneratorNode};
use crate::rdtsc;
pub(crate) use crate::{BatchRx, BatchTx};
use crossbeam_channel::Receiver;
use separator::Separatable;
use wabrix_api::helpers::parse_suffixed_number;
use wabrix_api::{StandardOpcode, MAX_BATCH_SIZE, RX_TIMESTAMP_METADATA_KEY};
use wabrix_base::common::formatting::PreciseSeparator;
use wabrix_base::frame_registry::{set_tsc_frequency, set_worker_frame_registry};
use wabrix_base::node_instance_id::NodeInstanceId;
use wabrix_base::system::PlatformData;
use wabrix_base::telemetry::{TelemetryMetrics, TelemetryRegistry};
use wabrix_base::{ControlEvent, ControlEventResult, Directive, Node, NodeId, NodeIndex};
#[cfg(feature = "wasm")]
use wabrix_wasm::wasm_manager::WasmManager;
#[cfg(feature = "wasm")]
use wabrix_wasm::{WasmEngine, WasmReloadController, WasmReloadService};

/// Real-time priority used by the packet-processing workers.
///
/// SCHED_FIFO priorities range from 1 to 99 on Linux. Keep this below the
/// kernel/IRQ real-time priorities so a worker cannot prevent those from
/// running.
const WORKER_FIFO_PRIORITY: i32 = 50;

fn operational_state_payload(state: &PipelineLifecycle) -> u8 {
    match state {
        PipelineLifecycle::Running { .. } => 1,
        PipelineLifecycle::Paused | PipelineLifecycle::Stopping => 0,
    }
}

fn set_worker_fifo_scheduling(worker_id: usize) {
    let param = libc::sched_param {
        sched_priority: WORKER_FIFO_PRIORITY,
    };

    // pthread_setschedparam changes the policy of the calling thread only.
    // This is important because workers are created through Tokio's blocking
    // pool and must not change the policy of the whole process.
    let result =
        unsafe { libc::pthread_setschedparam(libc::pthread_self(), libc::SCHED_FIFO, &param) };

    if result == 0 {
        info!(
            "Worker {} scheduling policy set to SCHED_FIFO (priority {})",
            worker_id, WORKER_FIFO_PRIORITY
        );
    } else {
        let error = std::io::Error::from_raw_os_error(result);
        warn!(
            "Worker {} could not enable SCHED_FIFO (priority {}): {}. Continuing with the existing scheduling policy.",
            worker_id, WORKER_FIFO_PRIORITY, error
        );
    }
}

fn restore_worker_scheduling(worker_id: usize) {
    let param = libc::sched_param { sched_priority: 0 };
    let result =
        unsafe { libc::pthread_setschedparam(libc::pthread_self(), libc::SCHED_OTHER, &param) };

    if result != 0 {
        warn!(
            "Worker {} could not restore SCHED_OTHER: {}",
            worker_id,
            std::io::Error::from_raw_os_error(result)
        );
    }
}

/// Trait for managing XDP socket access
/// This abstracts away the details of how XDP sockets are stored and retrieved
/// RX and TX halves of one AF_XDP socket may be assigned to different workers.
pub trait XSocketRxTxProvider {
    /// Take the RX half of a socket for the requested worker.
    fn take_rx_socket(
        &mut self,
        worker_id: usize,
        queue_id: usize,
        interface: &str,
    ) -> Option<Box<dyn BatchRx + Send>>;

    /// Take the TX half of a socket for the requested worker.
    fn take_tx_socket(
        &mut self,
        worker_id: usize,
        queue_id: usize,
        interface: &str,
    ) -> Option<Box<dyn BatchTx + Send>>;
}

pub struct PipelineFactory;

impl PipelineFactory {
    /// returns a vector of nodes, and a vector of the indices of the source nodes in the pipeline
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub fn build(
        pipeline_instance: &PipelineInstance,
        worker_id: usize,
        xsocket_mgr: &mut dyn XSocketRxTxProvider,
        mut telemetry_registry: Option<&mut TelemetryRegistry>,
        platform_data: &PlatformData,
        #[cfg(feature = "wasm")] wasm_managers: &[Option<Arc<WasmManager>>],
        shared_state: Arc<crate::config::hot_config::SharedSystemState>,
    ) -> Result<(Vec<Box<dyn Node>>, Vec<usize>), String> {
        // --- PASS 1: ID Resolution ---
        // Map "string_id" -> NodeId
        // The vector index will be the NodeId index.
        let mut id_map: HashMap<String, NodeId> = HashMap::new();
        for (index, node_conf) in pipeline_instance.node_instances.iter().enumerate() {
            if id_map.contains_key(&node_conf.node_config.id) {
                return Err(format!("Duplicate Node ID: {}", node_conf.node_config.id));
            }
            id_map.insert(
                node_conf.node_config.id.clone(),
                NodeId::new(index as u32, node_conf.node_config.id.clone()),
            );
        }

        // =========================================================
        // --- PASS 1.2: Populate Initial Hot Configuration ---
        // =========================================================
        // Grab the specific RCU pointer for this pipeline
        let pipeline_rcu = shared_state
            .pipelines
            .get(&pipeline_instance.name)
            .expect("Pipeline RCU state not initialized!")
            .clone();

        // Create a vector pre-filled with defaults, sized exactly to our node count
        let mut fast_nodes = vec![HotNodeData::default(); pipeline_instance.node_instances.len()];
        let mut name_to_index = HashMap::new();
        // Resolve string routes to fast NodeIds
        let mut resolved_routes = Vec::new();

        for (index, node_conf) in pipeline_instance.node_instances.iter().enumerate() {
            name_to_index.insert(node_conf.node_config.id.clone(), index);

            for r_str in &node_conf.node_config.routes {
                let rid = id_map
                    .get(r_str)
                    .ok_or(format!("Route target '{}' not found", r_str))?
                    .clone();
                resolved_routes.push(rid);
            }
        }

        // =========================================================
        // --- PASS 1.5: Collect interface information from nodes ---
        // Map node_id -> interface name (for BatchTxNode and BatchRxNode)
        let mut node_interfaces: HashMap<String, String> = HashMap::new();
        for node_conf in &pipeline_instance.node_instances {
            if node_conf.node_config.node_type == "BatchTxNode"
                || node_conf.node_config.node_type == "BatchRxNode"
            {
                if let Some(iface) = node_conf.node_config.args.get("interface") {
                    node_interfaces.insert(node_conf.node_config.id.clone(), iface.clone());
                }
            }
        }

        // Validate that we have a node list
        let mut built_nodes: Vec<Option<Box<dyn Node>>> =
            Vec::with_capacity(pipeline_instance.node_instances.len());
        // Fill with None initially so we can insert at specific indices
        for _ in 0..pipeline_instance.node_instances.len() {
            built_nodes.push(None);
        }

        // --- PASS 2: Instantiation ---
        for node_instance in &pipeline_instance.node_instances {
            let my_id = id_map[&node_instance.node_config.id].clone();

            let mut node_impl: Box<dyn Node> = match node_instance.node_config.node_type.as_str() {
                // === 1. RX Node ===
                "BatchRxNode" => {
                    let next_str = node_instance.node_config.routes.first().ok_or(format!(
                        "Node {} missing routes[0]",
                        node_instance.node_config.id
                    ))?;
                    let next_id = id_map
                        .get(next_str)
                        .ok_or(format!(
                            "Node {} points to unknown next '{}'",
                            node_instance.node_config.id, next_str
                        ))?
                        .clone();

                    let iface = node_instance
                        .node_config
                        .args
                        .get("interface")
                        .ok_or(format!(
                            "RxNode {} missing 'interface' arg",
                            node_instance.node_config.id
                        ))?;

                    let queues = node_instance.node_config.queues.as_ref().ok_or_else(|| {
                        format!(
                            "Pipeline '{}' node '{}' (BatchRxNode) is missing a queue assignment",
                            pipeline_instance.name, node_instance.node_config.id
                        )
                    })?;
                    if queues.len() != 1 {
                        return Err(format!(
                            "Pipeline '{}' node '{}' (BatchRxNode) must have exactly one queue for worker {}, got {}",
                            pipeline_instance.name,
                            node_instance.node_config.id,
                            worker_id,
                            queues.len()
                        ));
                    }
                    let queue_id = queues[0] as usize;

                    // Parse batch_size from args (default: 64, max: MAX_BATCH_SIZE)
                    let batch_size = node_instance
                        .node_config
                        .effective_arg("batch_size")
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(64);
                    debug!(
                        "BatchRxNode {}: batch_size={}",
                        node_instance.node_config.id, batch_size
                    );

                    // Validate batch_size
                    if batch_size == 0 {
                        return Err(format!(
                            "BatchRxNode {}: batch_size must be > 0",
                            node_instance.node_config.id
                        ));
                    }
                    if batch_size > MAX_BATCH_SIZE {
                        return Err(format!(
                            "BatchRxNode {}: batch_size ({}) exceeds maximum of {}",
                            node_instance.node_config.id, batch_size, MAX_BATCH_SIZE
                        ));
                    }
                    // Take ownership of the RX component of the socket
                    let rx_source = xsocket_mgr
                        .take_rx_socket(worker_id, queue_id, iface)
                        .ok_or(format!(
                            "Could not find RX socket for queue {} / iface {}",
                            queue_id, iface
                        ))?;

                    let rx_timestamp_binding = node_instance
                        .node_config
                        .metadata_binding(RX_TIMESTAMP_METADATA_KEY);

                    Box::new(BatchRxNode::new(
                        my_id.clone(),
                        next_id,
                        rx_source,
                        batch_size,
                        rx_timestamp_binding,
                    ))
                }

                // === 2. PacketGenerator Node ===
                "PacketGenerator" => {
                    let next_str = node_instance.node_config.routes.first().ok_or(format!(
                        "Node {} missing routes[0]",
                        node_instance.node_config.id
                    ))?;
                    let next_id = id_map
                        .get(next_str)
                        .ok_or(format!(
                            "Node {} points to unknown next '{}'",
                            node_instance.node_config.id, next_str
                        ))?
                        .clone();

                    // Get UMEM ID
                    let umem_group_id = node_instance
                        .node_config
                        .args
                        .get("umem")
                        .ok_or(format!(
                            "PacketGenerator {} missing 'umem' in args",
                            node_instance.node_config.id
                        ))?
                        .parse::<usize>()
                        .map_err(|_| {
                            format!(
                                "PacketGenerator {} 'umem' must be a number",
                                node_instance.node_config.id
                            )
                        })?;
                    // e.g. args = { pps = "1M" }
                    let pps: u64 =
                        if let Some(pps_str) = node_instance.node_config.effective_arg("pps") {
                            parse_suffixed_number(pps_str).map_err(|e| {
                                format!(
                                    "PacketGenerator {}: invalid pps: {}",
                                    node_instance.node_config.id, e
                                )
                            })?
                        } else {
                            1_000
                        };
                    if pps == 0 {
                        return Err(format!(
                            "PacketGenerator {}: pps must be greater than 0",
                            node_instance.node_config.id
                        ));
                    }

                    // Get packets per iteration (default to 256)
                    let batch_size = node_instance
                        .node_config
                        .effective_arg("batch_size")
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(256);

                    // Validate batch size
                    if batch_size > MAX_BATCH_SIZE {
                        return Err(format!(
                            "PacketGenerator {}: batch_size ({}) exceeds maximum of {}",
                            node_instance.node_config.id, batch_size, MAX_BATCH_SIZE
                        ));
                    }

                    // Get packets_to_generate: accepts "packets_to_generate" (raw number) or
                    // "no-packets" (human-readable like ipblower's --no-packets, e.g. "100K")
                    let packets_to_generate = node_instance
                        .node_config
                        .effective_arg("packet_count")
                        .and_then(|s| parse_suffixed_number(s).ok())
                        .or_else(|| {
                            node_instance
                                .node_config
                                .args
                                .get("no-packets")
                                .and_then(|s| parse_suffixed_number(s).ok())
                        })
                        .unwrap_or(0);

                    // Find the eventual sink node by traversing the chain
                    use macaddr::MacAddr6;
                    let src_mac = {
                        let mut current_node_id = next_str.clone();
                        let mut visited = std::collections::HashSet::new();
                        let mut found_interface: Option<String> = None;

                        // Traverse the chain to find a BatchTxNode
                        while let Some(current_node) = pipeline_instance
                            .node_instances
                            .iter()
                            .find(|n| n.node_config.id == current_node_id)
                        {
                            if visited.contains(&current_node_id) {
                                debug!(
                                    "PacketGenerator {}: Cycle detected in node chain",
                                    node_instance.node_config.id
                                );
                                break;
                            }
                            visited.insert(current_node_id.clone());

                            // Check if this node has an interface (BatchTxNode or BatchRxNode)
                            if let Some(iface) = node_interfaces.get(&current_node_id) {
                                found_interface = Some(iface.clone());
                                break;
                            }

                            // Move to next node if it exists
                            if let Some(next) = current_node.node_config.routes.first() {
                                current_node_id = next.clone();
                            } else {
                                // Reached end of chain
                                break;
                            }
                        }

                        // Try to get MAC address from found interface
                        if let Some(iface) = found_interface {
                            use wabrix_base::system::get_mac_from_ifname;
                            match get_mac_from_ifname(&iface) {
                                Ok(mac) => {
                                    debug!(
                                        "PacketGenerator {}: Using MAC {} from interface {}",
                                        node_instance.node_config.id, mac, iface
                                    );
                                    mac
                                }
                                Err(e) => {
                                    debug!(
                                        "Failed to get MAC address for interface {}: {}, using default 00:00:00:00:00:00",
                                        iface, e
                                    );
                                    MacAddr6::new(0, 0, 0, 0, 0, 0)
                                }
                            }
                        } else {
                            // Default MAC (all zeros) if no sink node found with interface
                            debug!(
                                "PacketGenerator {}: No sink node with interface found in chain, using default MAC 00:00:00:00:00:00",
                                node_instance.node_config.id
                            );
                            MacAddr6::new(0, 0, 0, 0, 0, 0)
                        }
                    };
                    // Parse combined "dst" arg: "ip:mac" format (e.g. "192.168.177.1:08:bf:b8:0a:0b:0c"),
                    // matching ipblower's --dst option but using ':' as the ip/mac separator.
                    // Individual "dst_ip" and "dst_mac" args take precedence if also present.
                    let (dst_from_combined_ip, dst_from_combined_mac) = node_instance
                        .node_config
                        .effective_arg("dst")
                        .and_then(|s| {
                            // The IP is dotted-decimal; split on the first ':' to separate it from the MAC.
                            s.find(':').map(|pos| (&s[..pos], &s[pos + 1..]))
                        })
                        .map(|(ip_str, mac_str)| {
                            let ip = ip_str.parse::<std::net::Ipv4Addr>().ok();
                            let mac = {
                                let parts: Vec<&str> = mac_str.split(':').collect();
                                if parts.len() == 6 {
                                    let bytes: Result<Vec<u8>, _> =
                                        parts.iter().map(|p| u8::from_str_radix(p, 16)).collect();
                                    bytes
                                        .ok()
                                        .map(|b| MacAddr6::new(b[0], b[1], b[2], b[3], b[4], b[5]))
                                } else {
                                    None
                                }
                            };
                            (ip, mac)
                        })
                        .unwrap_or((None, None));

                    // Parse destination IP from args (default to 192.168.177.1)
                    let dst_ip = node_instance
                        .node_config
                        .effective_arg("dst_ip")
                        .and_then(|s| s.parse::<std::net::Ipv4Addr>().ok())
                        .or(dst_from_combined_ip)
                        .unwrap_or(std::net::Ipv4Addr::new(192, 168, 177, 1));

                    // Parse destination MAC from args (default to 08:bf:b8:0a:0b:0c)
                    let dst_mac = node_instance
                        .node_config
                        .effective_arg("dst_mac")
                        .and_then(|s| {
                            let parts: Vec<&str> = s.split(':').collect();
                            if parts.len() == 6 {
                                let bytes: Result<Vec<u8>, _> =
                                    parts.iter().map(|p| u8::from_str_radix(p, 16)).collect();
                                bytes
                                    .ok()
                                    .map(|b| MacAddr6::new(b[0], b[1], b[2], b[3], b[4], b[5]))
                            } else {
                                None
                            }
                        })
                        .or(dst_from_combined_mac)
                        .unwrap_or(MacAddr6::new(0x08, 0xbf, 0xb8, 0x0a, 0x0b, 0x0c));

                    // 3. Inject it into the fast_nodes array
                    let index = *name_to_index
                        .get(&node_instance.node_config.id)
                        .ok_or(format!("Node {} not found", node_instance.node_config.id))?;
                    fast_nodes[index] = HotNodeData {
                        routes: vec![next_id.clone()],
                        dynamic_state: NodeDynamicState::Generator {
                            state: GenState::Idle,
                            pps_limit: pps,
                            packet_limit: packets_to_generate,
                            batch_size: batch_size as u32,
                            dst_ip,
                            dst_mac,
                        },
                    };

                    let min_interbatch_gap = compute_min_interbatch_gap(
                        platform_data.tsc_frequency,
                        pps,
                        batch_size as u32,
                    );
                    debug!(
                        "PacketGenerator {}: pps={}, batch_size={}, packets_to_generate={}, min_interbatch_gap={}, src_mac={}, dst_ip={}, dst_mac={}",
                        node_instance.node_config.id, pps, batch_size, packets_to_generate, min_interbatch_gap, src_mac, dst_ip, dst_mac
                    );

                    // Detect if this generator should start immediately (ipblower)
                    // or start idle (wabrix GUI). Default to false. ipblower sets autostart="true".
                    let autostart = node_instance
                        .node_config
                        .args
                        .get("autostart")
                        .map(|s| s.to_lowercase() == "true")
                        .unwrap_or(false);

                    let tm_total = Arc::new(CachePadded::new(AtomicU64::new(0)));
                    let tm_this_run = Arc::new(CachePadded::new(AtomicU64::new(0)));
                    let tm_avg_cycles = Arc::new(CachePadded::new(AtomicU64::new(0)));
                    let tm_pps = Arc::new(CachePadded::new(AtomicU64::new(0)));
                    let tm_is_running = Arc::new(AtomicBool::new(false));
                    let tm_force_sync = Arc::new(AtomicBool::new(false));
                    if let Some(ref mut reg) = telemetry_registry {
                        reg.register(TelemetryMetrics {
                            node_id: format!(
                                "{}/{}",
                                pipeline_instance.name, node_instance.node_config.id
                            ),
                            counter_names: Arc::new(RwLock::new(vec![
                                "total_generated".to_string(),
                                "pkts_this_run".to_string(),
                                "total_cycles".to_string(),
                                "pps_last_run".to_string(),
                            ])),
                            counters_pkts: vec![
                                tm_total.clone(),
                                tm_this_run.clone(),
                                tm_avg_cycles.clone(),
                                tm_pps.clone(),
                            ],
                            counters_bytes: vec![Arc::new(CachePadded::new(AtomicU64::new(0)))],
                            active_flag: Some(tm_is_running.clone()),
                            force_sync_flag: Some(tm_force_sync.clone()),
                            histograms: vec![],
                        });
                    }

                    // =========================================================
                    // NEW: Resolve WASM properties if the feature is enabled
                    // =========================================================
                    #[cfg(feature = "wasm")]
                    let (wasm_mgr_opt, wasm_path_opt) =
                        if let Some(path) = node_instance.node_config.args.get("wasm_file_path") {
                            let manager = wasm_managers[umem_group_id].as_ref().ok_or(format!(
                                "PacketGenerator {}: no WasmManager for umem {}",
                                node_instance.node_config.id, umem_group_id
                            ))?;

                            (Some(manager.as_ref()), Some(path.as_str()))
                        } else {
                            (None, None)
                        };

                    Box::new(GeneratorNode::new(
                        my_id.clone(),
                        next_id,
                        umem_group_id,
                        worker_id,
                        batch_size as u32,
                        pps,
                        min_interbatch_gap,
                        packets_to_generate,
                        src_mac,
                        dst_ip,
                        dst_mac,
                        pipeline_rcu.clone(),
                        index,
                        autostart,
                        tm_total,
                        tm_this_run,
                        tm_avg_cycles,
                        tm_pps,
                        tm_is_running,
                        // Inject the conditionally compiled WASM arguments
                        #[cfg(feature = "wasm")]
                        wasm_mgr_opt,
                        #[cfg(feature = "wasm")]
                        wasm_path_opt,
                        #[cfg(feature = "wasm")]
                        node_instance
                            .node_config
                            .node_data
                            .clone()
                            .unwrap_or_default(),
                        platform_data.clone(),
                    ))
                }

                // === 3. TX Node ===
                "BatchTxNode" => {
                    let iface = node_instance
                        .node_config
                        .args
                        .get("interface")
                        .ok_or(format!(
                            "TxNode {} missing 'interface' arg",
                            node_instance.node_config.id
                        ))?;

                    let queues = node_instance.node_config.queues.as_ref().ok_or_else(|| {
                        format!(
                            "Pipeline '{}' node '{}' (BatchTxNode) is missing a queue assignment",
                            pipeline_instance.name, node_instance.node_config.id
                        )
                    })?;
                    if queues.len() != 1 {
                        return Err(format!(
                            "Pipeline '{}' node '{}' (BatchTxNode) must have exactly one queue for worker {}, got {}",
                            pipeline_instance.name,
                            node_instance.node_config.id,
                            worker_id,
                            queues.len()
                        ));
                    }
                    let queue_id = queues[0] as usize;

                    // Take ownership of the TX component of the socket
                    let tx_sink = xsocket_mgr
                        .take_tx_socket(worker_id, queue_id, iface)
                        .ok_or(format!(
                            "Could not find TX socket for queue {} / iface {}",
                            queue_id, iface
                        ))?;

                    Box::new(BatchTxNode::new(my_id.clone(), tx_sink))
                }

                // === 4. Drop Node ===
                "DropNode" => {
                    let dropped_pkts = Arc::new(CachePadded::new(AtomicU64::new(0)));
                    if let Some(ref mut reg) = telemetry_registry {
                        reg.register(TelemetryMetrics {
                            node_id: format!(
                                "{}/{}",
                                pipeline_instance.name, node_instance.node_config.id
                            ),
                            counter_names: Arc::new(RwLock::new(vec!["dropped".to_string()])),
                            counters_pkts: vec![dropped_pkts.clone()],
                            counters_bytes: vec![Arc::new(CachePadded::new(AtomicU64::new(0)))],
                            active_flag: None,
                            force_sync_flag: None,
                            histograms: vec![],
                        });
                    }
                    Box::new(DropNode::new(my_id.clone(), Some(dropped_pkts)))
                }

                // === 5. FastParser Node ===
                "FastParserNode" => {
                    let next_str = node_instance.node_config.routes.first().ok_or(format!(
                        "Node {} missing routes[0]",
                        node_instance.node_config.id
                    ))?;
                    let next_id = id_map
                        .get(next_str)
                        .ok_or(format!(
                            "Node {} points to unknown next '{}'",
                            node_instance.node_config.id, next_str
                        ))?
                        .clone();

                    Box::new(FastParserNode::new(my_id.clone(), next_id))
                }

                // === 7. Wasm Engine ===
                #[cfg(feature = "wasm")]
                "WasmEngine" => {
                    let node_type = node_instance.node_config.node_type.as_str();

                    let wasm_path = node_instance
                        .node_config
                        .effective_arg("wasm_file_path")
                        .ok_or_else(|| {
                            format!(
                                "{} {} missing 'wasm_file_path' in args",
                                node_type, node_instance.node_config.id
                            )
                        })?;

                    let umem_id = node_instance
                        .node_config
                        .args
                        .get("umem")
                        .ok_or_else(|| {
                            format!(
                                "{} {} missing 'umem' in args",
                                node_type, node_instance.node_config.id
                            )
                        })?
                        .parse::<usize>()
                        .map_err(|_| {
                            format!(
                                "{} {} 'umem' must be a number",
                                node_type, node_instance.node_config.id
                            )
                        })?;

                    let manager = wasm_managers[umem_id].as_ref().ok_or_else(|| {
                        format!(
                            "{} {}: no WasmManager for umem {}",
                            node_type, node_instance.node_config.id, umem_id
                        )
                    })?;

                    if node_instance.node_config.routes.len() > 255 {
                        return Err(format!(
                            "{} {} cannot have more than 255 routes",
                            node_type, node_instance.node_config.id
                        ));
                    }
                    // ==========================================================
                    // DYNAMIC ROUTING TABLE BUILDER
                    // Loop through however many routes the user provided in TOML
                    // ==========================================================
                    let mut routing_table =
                        Vec::with_capacity(node_instance.node_config.routes.len());
                    for route_name in &node_instance.node_config.routes {
                        let target_id = id_map
                            .get(route_name)
                            .ok_or_else(|| {
                                format!(
                                    "{} {}: route target '{}' not found",
                                    node_type, node_instance.node_config.id, route_name
                                )
                            })?
                            .clone();
                        routing_table.push(target_id);
                    }

                    let umem_info = manager.umem();
                    let mailbox_offset = umem_info.mailbox_offset(0);

                    // The initial instance needs merged startup data (base plus hot)
                    // while planning timers, before its first process-batch callback.
                    let combined_node_data = node_instance.node_config.startup_node_data();

                    // Keep the stable base separately: a later WASM reload combines it
                    // with the latest hot_node_data instead of reusing a stale snapshot.
                    let mut base_node_data = node_instance
                        .node_config
                        .node_data
                        .clone()
                        .unwrap_or_default();
                    node_instance
                        .node_config
                        .add_metadata_bindings(&mut base_node_data);
                    if let Some(batch_size) = node_instance.node_config.args.get("batch_size") {
                        base_node_data.insert("batch_size".to_string(), batch_size.clone());
                    }
                    if let Some(batch_size_variance) =
                        node_instance.node_config.args.get("batch_size_variance")
                    {
                        base_node_data.insert(
                            "batch_size_variance".to_string(),
                            batch_size_variance.clone(),
                        );
                    }
                    let hot_node_data = node_instance.node_config.wasm_hot_node_data();

                    use wabrix_wasm::WasmEngine;
                    let wasm_engine = WasmEngine::new(
                        my_id.clone(),
                        pipeline_instance.name.clone(),
                        worker_id,
                        pipeline_instance.worker_index,
                        manager.clone(),
                        wasm_path,
                        routing_table,
                        umem_id as u8,
                        combined_node_data,
                        base_node_data,
                        hot_node_data,
                        platform_data,
                        mailbox_offset,
                    )?;
                    if let Some(registry) = telemetry_registry.as_mut() {
                        registry.register_metrics(
                            format!(
                                "{}/{}",
                                pipeline_instance.name, node_instance.node_config.id
                            ),
                            wasm_engine.telemetry_metrics().clone(),
                        );
                    }
                    Box::new(wasm_engine)
                }
                _ => {
                    return Err(format!(
                        "Unknown Node Type: {}",
                        node_instance.node_config.node_type
                    ))
                }
            };

            if let Some(desired_state) = node_instance.node_config.desired_state.as_ref() {
                let event = ControlEvent {
                    address_pattern: "*".to_string(),
                    opcode: StandardOpcode::SetOperationalState as u32,
                    payload: vec![operational_state_payload(desired_state)],
                };
                match node_impl.handle_control_event(&event) {
                    ControlEventResult::Handled => {}
                    result => warn!(
                        "Node '{}' rejected startup operational state {:?}: {:?}",
                        node_instance.node_config.id, desired_state, result
                    ),
                }
            }

            // Place the built node into the vector at the index corresponding to its NodeId
            built_nodes[usize::from(&my_id)] = Some(node_impl);
        }

        // Unwrap Options (we guaranteed one for every index)
        let final_nodes = built_nodes.into_iter().map(|n| n.unwrap()).collect();

        // Store the fully-populated hot config now that all nodes have been initialised.
        let (lifecycle_state, startup_delay_ms) = match pipeline_instance.desired_state.as_ref() {
            Some(PipelineLifecycle::Running {
                delay_ms: Some(delay_ms),
            }) => (Some(PipelineLifecycle::Paused), Some(*delay_ms)),
            state => (state.cloned(), None),
        };
        pipeline_rcu.store(Arc::new(HotPipelineConfig {
            fast_nodes,
            name_to_index,
            poll_frequency: pipeline_instance.poll_frequency,
            lifecycle_state,
            startup_delay_ms,
            delayed_start_at: None,
        }));

        // =========================================================
        // --- PASS 3: Topological Source Detection (In-Degree = 0)
        // =========================================================
        // Create an array to count how many times each node is targeted
        let mut in_degrees = vec![0; pipeline_instance.node_instances.len()];

        for node_conf in &pipeline_instance.node_instances {
            // Count routes
            for route_str in &node_conf.node_config.routes {
                if let Some(target_id) = id_map.get(route_str) {
                    in_degrees[target_id.index as usize] += 1;
                }
            }
        }

        // Any node with an in-degree of 0 is mathematically a Source Node
        let source_indices: Vec<usize> = in_degrees
            .into_iter()
            .enumerate()
            .filter(|(_, degree)| *degree == 0)
            .map(|(index, _)| index)
            .collect();

        if source_indices.is_empty() {
            log::warn!(
                "Pipeline '{}' forms a closed loop with no entry points! It will never execute.",
                pipeline_instance.name
            );
        }

        // Return both the nodes and the source indices
        Ok((final_nodes, source_indices))
    }
}

/// Node kind cached at construction so runtime stats and lifecycle checks avoid
/// repeatedly downcasting every node trait object.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NodeKind {
    Other,
    Generator,
    BatchRx,
}

/// Cached identity and kind for one pipeline node.
struct NodeMetadata {
    node_id: Arc<NodeId>,
    kind: NodeKind,
}

/// PipelineRunner executes a pipeline DAG
///
/// This is the core execution engine that:
/// 1. Maintains the node DAG (directed acyclic graph)
/// 2. Executes nodes by following Directive instructions
/// 3. Integrates with Tokio for async coordination
/// 4. Manages batch lifecycle and memory reuse
///
/// Execution model:
/// - Start at the root node (typically a BatchRxNode at index 0)
/// - Process returns a Directive (Next, Split, or Stop)
/// - Follow the directive to continue execution through the DAG
/// - Reuse batch memory across iterations for cache efficiency
/// - Runs in tight synchronous loop within spawn_blocking
pub struct PipelineRunner {
    /// The pipeline name (for logging/debugging)
    name: String,
    /// Position of this runner within its owning pipeline's `workers` list.
    /// Combined with `name`, uniquely identifies one instance; the worker/core is
    /// derived as `workers[instance_index]`. Used for pure-pipeline addressing.
    instance_index: u32,
    /// Worker ID this pipeline belongs to
    worker_id: usize,
    /// Vector of nodes indexed by NodeId
    /// nodes[0] is always the root (entry point)
    nodes: Vec<Box<dyn Node>>,
    /// Tracks the source node IDs for each entry point
    source_indices: Vec<usize>,
    /// The parallel array of rich identities for routing
    node_identities: Vec<NodeInstanceId>,
    /// The runner holds the control channel, not the nodes
    control_rx: Option<Receiver<Arc<ControlEvent>>>,
    /// Reusable batch container to avoid allocations
    /// Cleared and reused on each execution
    working_batch: crate::Batch,
    /// Suspended TX branch; its unsent packets stay in working_batch.
    retry_node: Option<NodeIndex>,
    /// Continue with the next source once the suspended branch drains.
    next_source_pos: usize,
    /// Split continuations keep ownership of unvisited sibling branches.
    /// A DAG cannot nest deeper than its node count, so reserve that capacity
    /// at setup to avoid allocating a continuation stack on the hot path.
    branch_stack: Vec<std::vec::IntoIter<(NodeIndex, crate::Batch)>>,
    /// Statistics
    packets_processed: u64,
    runs_with_work: u64,
    runs_idle: u64,
    timer_only_runs: u64,
    load_cycles: u64,
    idle_cycles: u64,
    full_batch_count: usize,
    /// Cache the indices of nodes that need timers
    timer_indices: Vec<usize>,
    /// Cached per-node metadata used by `stats()` and lifecycle checks.
    node_metadata: Vec<NodeMetadata>,
    /// Cache generator indices so one-shot shutdown avoids scanning/downcasting
    /// every node on each worker loop iteration.
    generator_indices: Vec<usize>,
    /// Cache BatchRx indices for updating profiling data from their RX sources.
    #[cfg(feature = "profiling")]
    rx_indices: Vec<usize>,
    /// Cache the indices of WasmEngine nodes whose guest stop flags are polled.
    #[cfg(feature = "wasm")]
    wasm_stop_check_indices: Vec<usize>,
    /// Owns Wasm reload staging and retirement; polled only at timer/control boundaries.
    #[cfg(feature = "wasm")]
    wasm_reload_controller: WasmReloadController,
    last_timer_poll: u64,
    /// Cached cycle interval for timer polling; refreshed when hot config changes.
    timer_poll_frequency: u64,
    timer_poll_interval_cycles: u64,
    tsc_freq: u64,
    /// RCU handle for this pipeline's hot config — poll_frequency is read from here at runtime
    pipeline_rcu: Arc<ArcSwap<HotPipelineConfig>>,
    /// Set by a control event to request that this runner stop and log its stats.
    requested_stop: bool,
}

impl PipelineRunner {
    /// Create a new PipelineRunner from a built node DAG
    ///
    /// # Arguments
    /// * `name` - Pipeline name for identification
    /// * `worker_id` - Worker ID this pipeline belongs to
    /// * `nodes` - Vector of nodes where nodes[0] is the root entry point
    /// * `source_indices` - Vector of source node indices (0-based)
    /// # Returns
    /// Result containing the PipelineRunner or an error if nodes is empty
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        name: String,
        worker_id: usize,
        nodes: Vec<Box<dyn Node>>,
        source_indices: Vec<usize>,
        node_identities: Vec<NodeInstanceId>,
        control_rx: Option<Receiver<Arc<ControlEvent>>>,
        tsc_freq: u64,
        pipeline_rcu: Arc<ArcSwap<HotPipelineConfig>>,
    ) -> Result<Self, String> {
        if nodes.is_empty() {
            return Err("Pipeline must have at least one node".to_string());
        }

        // We can just use the batch count of the first source node (or fallback to max)
        let first_source = source_indices.first().copied().unwrap_or(0);
        let full_batch_count = nodes[first_source]
            .full_batch_count()
            .unwrap_or(MAX_BATCH_SIZE as u32) as usize;

        // Pre-calculate which nodes want timers during setup
        let timer_indices: Vec<usize> = nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| node.requires_timers())
            .map(|(index, _)| index)
            .collect();

        // Cache node kinds and identities once so `stats()` and lifecycle checks
        // do not repeatedly downcast trait objects or clone NodeId strings.
        let node_metadata: Vec<NodeMetadata> = nodes
            .iter()
            .map(|node| {
                let node_ref = &**node as &dyn std::any::Any;
                let kind = if node_ref.is::<GeneratorNode>() {
                    NodeKind::Generator
                } else if node_ref.is::<crate::nodes::BatchRxNode>() {
                    NodeKind::BatchRx
                } else {
                    NodeKind::Other
                };
                NodeMetadata {
                    node_id: Arc::new(node.id().clone()),
                    kind,
                }
            })
            .collect();

        let generator_indices: Vec<usize> = node_metadata
            .iter()
            .enumerate()
            .filter(|(_, metadata)| metadata.kind == NodeKind::Generator)
            .map(|(index, _)| index)
            .collect();

        #[cfg(feature = "profiling")]
        let rx_indices: Vec<usize> = node_metadata
            .iter()
            .enumerate()
            .filter(|(_, metadata)| metadata.kind == NodeKind::BatchRx)
            .map(|(index, _)| index)
            .collect();

        // Pre-calculate which nodes are WasmEngines so timer ticks avoid scanning
        // and downcasting every node in the pipeline.
        #[cfg(feature = "wasm")]
        let wasm_stop_check_indices: Vec<usize> = nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| {
                let node_ref = &**node as &dyn std::any::Any;
                node_ref.is::<WasmEngine>()
            })
            .map(|(index, _)| index)
            .collect();

        // Every node in one runner shares the same pipeline and instance index;
        // derive it from the first identity so callers need not pass it explicitly.
        let instance_index = node_identities
            .first()
            .map(|identity| identity.instance_index)
            .unwrap_or_default();

        let branch_stack = Vec::with_capacity(nodes.len());
        Ok(PipelineRunner {
            name,
            instance_index,
            worker_id,
            nodes,
            source_indices,
            node_identities,
            control_rx,
            working_batch: crate::Batch::new(),
            retry_node: None,
            next_source_pos: 0,
            branch_stack,
            packets_processed: 0,
            runs_with_work: 0,
            runs_idle: 0,
            timer_only_runs: 0,
            load_cycles: 0,
            idle_cycles: 0,
            full_batch_count,
            last_timer_poll: 0,
            timer_indices,
            node_metadata,
            generator_indices,
            #[cfg(feature = "profiling")]
            rx_indices,
            #[cfg(feature = "wasm")]
            wasm_stop_check_indices,
            #[cfg(feature = "wasm")]
            wasm_reload_controller: WasmReloadController::default(),
            timer_poll_frequency: 0,
            timer_poll_interval_cycles: 0,
            tsc_freq,
            pipeline_rcu,
            requested_stop: false,
        })
    }

    /// Request that this runner stop at the next control boundary and log its stats.
    pub fn request_stop(&mut self) {
        if !self.requested_stop {
            self.requested_stop = true;
            // Trace: only the actual retirement (and its statistics summary) is
            // reported at INFO. The trigger source is already visible from whatever
            // dispatched this request, so don't add a duplicate INFO line.
            log::trace!(
                "Worker {} pipeline '{}' (instance {}) received stop request",
                self.worker_id,
                self.name,
                self.instance_index
            );
        }
    }

    /// Whether a stop was requested for this runner.
    pub fn stop_requested(&self) -> bool {
        self.requested_stop
    }

    /// The position of this instance within its owning pipeline's `workers` list.
    pub fn instance_index(&self) -> u32 {
        self.instance_index
    }

    /// True when `pattern` selects this runner's pipeline instance, regardless of any
    /// node segments. The first two segments are the pipeline name and instance index;
    /// node fields (if present) only narrow which nodes within the runner are addressed.
    fn address_targets_this_instance(&self, pattern: &str) -> bool {
        if pattern == "*" || pattern.is_empty() {
            return true;
        }
        let parts: Vec<&str> = pattern.split('/').collect();
        // The grammar requires at least {pipeline}/{instance}.
        if parts.len() < 2 {
            return false;
        }
        let name_matches =
            parts[0] == "*" || parts[0].eq_ignore_ascii_case(self.name.as_str());
        let instance_matches = parts[1] == "*"
            || parts[1].eq_ignore_ascii_case(self.instance_index.to_string().as_str());
        name_matches && instance_matches
    }

    /// True when `pattern` is a pipeline-level address (exactly two segments) that does
    /// not name any node. Such addresses target the runner itself and are not forwarded.
    fn is_pipeline_only_address(pattern: &str) -> bool {
        if pattern == "*" || pattern.is_empty() {
            return false;
        }
        let parts: Vec<&str> = pattern.split('/').collect();
        parts.len() == 2
    }

    /// PRIVATE HELPER: Resolves the Directive chain through the DAG.
    /// This allows us to use the exact same routing logic for normal traffic AND timer traffic.
    #[inline(always)]
    fn execute_directive_chain(&mut self, mut directive: Directive) {
        loop {
            match directive {
                Directive::Next(next_id) => {
                    let next_idx = usize::from(next_id);
                    if next_idx >= self.nodes.len() {
                        log::error!("Pipeline '{}': Invalid NodeId {}", self.name, next_idx);
                        directive = Directive::Stop;
                        continue;
                    }
                    log::trace!("Pipeline '{}': Executing Next Node {}", self.name, next_idx);
                    directive = self.nodes[next_idx].process(&mut self.working_batch);
                }
                Directive::Split(branches) => {
                    // Retain the existing split allocation rather than copy
                    // packets into a separate retry queue. The preallocated
                    // stack also handles nested branches uniformly.
                    self.branch_stack.push(branches.into_iter());
                    directive = Directive::Stop;
                }
                Directive::Retry(next_id) => {
                    self.retry_node = Some(next_id);
                    return;
                }
                Directive::Stop => {
                    let next_branch = loop {
                        let Some(branches) = self.branch_stack.last_mut() else {
                            break None;
                        };
                        if let Some(branch) = branches.next() {
                            break Some(branch);
                        }
                        self.branch_stack.pop();
                    };
                    if let Some((next_id, batch)) = next_branch {
                        self.working_batch = batch;
                        directive = Directive::Next(next_id);
                    } else {
                        return;
                    }
                }
            }
        }
    }
    /// Execute one iteration of the pipeline
    ///
    /// This follows the Run-To-Completion (RTC) model:
    /// 1. Iterate over all entry points in the DAG (source nodes)
    /// 2. Process batch and get directive
    /// 3. Follow directive to next node(s)
    /// 4. Continue until Stop directive or error
    ///
    /// Returns (packets_processed, status_code, timer_or_retry_work_done).
    pub fn run_iteration(&mut self) -> (u32, i32, bool) {
        let iteration_start = rdtsc();

        // Lifecycle Check: use a non-owning ArcSwap guard instead of load_full().
        // The hot config changes only on control-plane writes, so cloning the Arc
        // (atomic RMW + later decrement) on every tight-loop iteration is wasted.
        let paused = {
            let hot = self.pipeline_rcu.load();
            if matches!(
                hot.lifecycle_state.as_ref(),
                Some(PipelineLifecycle::Paused)
            ) {
                if let Some(delay_ms) = hot.startup_delay_ms {
                    match hot.delayed_start_at {
                        None => {
                            let mut scheduled = (**hot).clone();
                            scheduled.delayed_start_at =
                                Some(Instant::now() + Duration::from_millis(delay_ms));
                            self.pipeline_rcu.store(Arc::new(scheduled));
                            true
                        }
                        Some(deadline) if Instant::now() >= deadline => {
                            let mut running = (**hot).clone();
                            running.lifecycle_state =
                                Some(PipelineLifecycle::Running { delay_ms: None });
                            running.startup_delay_ms = None;
                            running.delayed_start_at = None;
                            self.pipeline_rcu.store(Arc::new(running));
                            false
                        }
                        Some(_) => true,
                    }
                } else {
                    true
                }
            } else {
                false
            }
        };

        if paused {
            self.idle_cycles += rdtsc() - iteration_start;
            return (0, 0, false);
        }

        let mut total_packets = 0;
        let mut timer_work_done = false;
        // Resume at TX, not at the source/parser/WASM nodes. Each blocked TX
        // gets just one attempt per iteration so other pipelines stay runnable.
        let retry_work_done = if let Some(next_id) = self.retry_node.take() {
            self.execute_directive_chain(Directive::Next(next_id));
            true
        } else {
            false
        };

        // =========================================================
        //    INGRESS: Process all entry points in the DAG
        // =========================================================
        while self.retry_node.is_none() && self.next_source_pos < self.source_indices.len() {
            let source_pos = self.next_source_pos;
            self.next_source_pos += 1;
            let source_idx = self.source_indices[source_pos];
            self.working_batch.clear();
            log::trace!(
                "Pipeline '{}': Processing batch from source {}",
                self.name,
                source_idx
            );

            let directive = self.nodes[source_idx].process(&mut self.working_batch);
            total_packets += self.working_batch.len() as u32;

            self.execute_directive_chain(directive);
        }
        if self.retry_node.is_none() {
            self.next_source_pos = 0;
        }

        // Safely check elapsed time, preventing potential underflow
        let now = rdtsc();
        if now.saturating_sub(self.last_timer_poll) > self.timer_poll_interval_cycles {
            // poll_frequency changes only on control-plane writes; sample it at
            // timer boundaries instead of clamping and comparing every iteration.
            let poll_frequency = self.pipeline_rcu.load().poll_frequency.max(1);
            if poll_frequency != self.timer_poll_frequency {
                self.timer_poll_frequency = poll_frequency;
                self.timer_poll_interval_cycles = self.tsc_freq / poll_frequency;
            }
            self.last_timer_poll = now;

            // =========================================================
            //    TIMERS: Process asynchronous events
            // =========================================================
            #[cfg(feature = "wasm")]
            if self.wasm_reload_controller.has_work() {
                self.wasm_reload_controller.poll_ready(&mut self.nodes);
            }

            // A WASM guest may request its own pipeline to stop via the
            // engine-control interface. Poll the precomputed WasmEngine indices'
            // shared flags and fold them into the same retirement + stats-logging
            // path as a StopPipeline.
            #[cfg(feature = "wasm")]
            {
                for &idx in &self.wasm_stop_check_indices {
                    let any_ref = &*self.nodes[idx] as &dyn std::any::Any;
                    if let Some(engine) = any_ref.downcast_ref::<WasmEngine>() {
                        if engine.guest_stop_requested() && !self.requested_stop {
                            self.request_stop();
                            break;
                        }
                    }
                }
            }

            for timer_pos in 0..self.timer_indices.len() {
                // Timers can generate packets too. Do not overwrite the held
                // batch or admit more traffic while a TX branch is blocked.
                if self.retry_node.is_some() {
                    break;
                }
                let idx = self.timer_indices[timer_pos];
                self.working_batch.clear();

                let directive = self.nodes[idx].poll_timers(&mut self.working_batch, now);

                if !matches!(directive, Directive::Stop) {
                    timer_work_done = true;
                    self.execute_directive_chain(directive);
                }
            }

            // =========================================================
            //    CONTROL EVENTS: Runner acts as the Router
            // =========================================================
            let drained: Vec<Arc<ControlEvent>> = match &mut self.control_rx {
                Some(rx) => std::iter::from_fn(|| rx.try_recv().ok()).collect(),
                None => Vec::new(),
            };
            if !drained.is_empty() {
                for event in drained {
                    // Runner-level routing: a StopPipeline that selects this instance
                    // requests a stop for the whole runner.
                    if event.opcode == StandardOpcode::StopPipeline as u32
                        && self.address_targets_this_instance(&event.address_pattern)
                    {
                        self.request_stop();
                    }

                    // A pure pipeline-level address ({pipeline}/{instance}) targets the
                    // runner itself, not its nodes; do not forward it to any node.
                    if Self::is_pipeline_only_address(&event.address_pattern) {
                        continue;
                    }

                    for (idx, identity) in self.node_identities.iter().enumerate() {
                        if !identity.matches_pattern(&event.address_pattern) {
                            continue;
                        }

                        log::info!(
                            "Runner routing event opcode {} to node {}",
                            event.opcode,
                            identity.node_name
                        );
                        #[cfg(feature = "wasm")]
                        let result = if event.opcode == StandardOpcode::UpdateConfiguration as u32
                            && identity.node_type == "WasmEngine"
                        {
                            let node_any = &mut *self.nodes[idx] as &mut dyn std::any::Any;
                            match node_any.downcast_mut::<WasmEngine>() {
                                Some(engine) => self
                                    .wasm_reload_controller
                                    .handle_control_event(idx, engine, &event),
                                None => ControlEventResult::Unsupported,
                            }
                        } else {
                            self.nodes[idx].handle_control_event(&event)
                        };
                        #[cfg(not(feature = "wasm"))]
                        let result = self.nodes[idx].handle_control_event(&event);

                        match result {
                            ControlEventResult::Handled => {
                                log::debug!(
                                    "Control event opcode {} handled by node {}",
                                    event.opcode,
                                    identity.node_name
                                );
                            }
                            ControlEventResult::InvalidPayload => {
                                log::warn!(
                                    "Control event opcode {} rejected by node {}: invalid payload",
                                    event.opcode,
                                    identity.node_name
                                );
                            }
                            ControlEventResult::Unsupported => {
                                log::debug!(
                                    "Control event opcode {} unsupported by node {}",
                                    event.opcode,
                                    identity.node_name
                                );
                            }
                        }
                    }
                }
            }
        }

        // =========================================================
        //    STATISTICS & ADAPTIVE POLLING
        // =========================================================
        let iteration_cycles = rdtsc().saturating_sub(iteration_start);

        if total_packets > 0 || timer_work_done || retry_work_done {
            self.packets_processed += total_packets as u64;
            self.runs_with_work += 1;
            self.load_cycles = self.load_cycles.saturating_add(iteration_cycles);

            if timer_work_done && total_packets == 0 && !retry_work_done {
                self.timer_only_runs += 1;
            }
            // Report retry activity so the worker does not apply idle backoff
            // while a socket needs frequent servicing to release backpressure.
            (total_packets, 0, timer_work_done || retry_work_done)
        } else {
            self.runs_idle += 1;
            self.idle_cycles = self.idle_cycles.saturating_add(iteration_cycles);
            (0, 1, false)
        }
    }

    // Inside PipelineRunner implementation
    pub fn prepare_nodes(&mut self) -> anyhow::Result<()> {
        for node in &mut self.nodes {
            node.prepare()?;
        }
        Ok(())
    }

    /// Get the pipeline name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get worker ID
    pub fn worker_id(&self) -> usize {
        self.worker_id
    }

    /// Timer-driven pipelines must be polled at their configured frequency.
    /// Applying the worker's exponential idle backoff to them turns a timer
    /// that is not due yet into a false idle signal and makes subsequent ticks
    /// late.
    #[inline(always)]
    pub fn has_timer_nodes(&self) -> bool {
        !self.timer_indices.is_empty()
    }

    /// Get statistics
    pub fn stats(&mut self) -> PipelineStats {
        use std::any::Any;

        // Update profiling data from sources before collecting stats
        #[cfg(feature = "profiling")]
        for &idx in &self.rx_indices {
            let node_any = &mut *self.nodes[idx] as &mut dyn Any;
            if let Some(rx_node) = node_any.downcast_mut::<crate::nodes::BatchRxNode>() {
                rx_node.update_profiling_from_source();
            }
        }

        // Collect per-node statistics using cached node metadata.
        let node_stats: Vec<NodeStats> = self
            .nodes
            .iter()
            .zip(&self.node_metadata)
            .map(|(node, metadata)| {
                let node_ref = &**node as &dyn Any;
                let (burst_duration_cycles, burst_duration) =
                    if metadata.kind == NodeKind::Generator {
                        let gen_node = node_ref
                            .downcast_ref::<GeneratorNode>()
                            .expect("cached GeneratorNode metadata mismatch");
                        (
                            Some(gen_node.get_burst_duration_cycles()),
                            gen_node.get_burst_duration(),
                        )
                    } else {
                        (None, None)
                    };

                #[cfg(feature = "profiling")]
                let (
                    rx_loaded_cycles,
                    rx_empty_cycles,
                    rx_replenish_avg_cycles,
                    rx_replenish_total_cycles,
                    rx_replenish_calls,
                ) = if metadata.kind == NodeKind::BatchRx {
                    let rx_node = node_ref
                        .downcast_ref::<crate::nodes::BatchRxNode>()
                        .expect("cached BatchRxNode metadata mismatch");
                    (
                        Some(rx_node.loaded_cycles()),
                        Some(rx_node.empty_cycles()),
                        Some(rx_node.replenish_avg_cycles()),
                        Some(rx_node.replenish_total_cycles()),
                        Some(rx_node.replenish_calls()),
                    )
                } else {
                    (None, None, None, None, None)
                };

                NodeStats {
                    node_id: metadata.node_id.clone(),
                    packets_processed: node.processed_packets(),
                    burst_duration_cycles,
                    burst_duration,
                    #[cfg(feature = "profiling")]
                    profiling_cycles: node.profiling_cycles(),
                    #[cfg(feature = "profiling")]
                    rx_loaded_cycles,
                    #[cfg(feature = "profiling")]
                    rx_empty_cycles,
                    #[cfg(feature = "profiling")]
                    rx_replenish_avg_cycles,
                    #[cfg(feature = "profiling")]
                    rx_replenish_total_cycles,
                    #[cfg(feature = "profiling")]
                    rx_replenish_calls,
                }
            })
            .collect();

        PipelineStats {
            worker_id: self.worker_id,
            instance_index: self.instance_index,
            pipeline_name: self.name.clone(),
            tsc_frequency: self.tsc_freq,
            packets_processed: self.packets_processed,
            runs_with_work: self.runs_with_work,
            runs_idle: self.runs_idle,
            timer_only_runs: self.timer_only_runs,
            load_cycles: self.load_cycles,
            idle_cycles: self.idle_cycles,
            node_stats,
        }
    }

    /// Check if this pipeline contains a PacketGenerator
    pub fn has_generator(&self) -> bool {
        !self.generator_indices.is_empty()
    }

    /// Check if all PacketGenerators in this pipeline are finished
    /// Returns true only if we found at least one generator and all are finished
    pub fn has_all_finished_generators(&self) -> bool {
        // The generator can finish producing before its last TX burst drains.
        // Keep the worker alive until that burst and all split siblings finish.
        if self.retry_node.is_some() {
            return false;
        }
        if self.generator_indices.is_empty() {
            return false;
        }
        use std::any::Any;
        for &idx in &self.generator_indices {
            let node_ref = &*self.nodes[idx] as &dyn Any;
            let gen_node = node_ref
                .downcast_ref::<GeneratorNode>()
                .expect("cached GeneratorNode metadata mismatch");
            if !gen_node.is_finished() {
                return false; // Found an unfinished generator
            }
        }
        true
    }
}

/// Statistics for a pipeline runner
#[derive(Debug, Clone)]
pub struct PipelineStats {
    /// Worker this pipeline instance ran on.
    pub worker_id: usize,
    /// Position of this instance within its owning pipeline's `workers` list.
    pub instance_index: u32,
    pub pipeline_name: String,
    pub tsc_frequency: u64,
    pub packets_processed: u64,
    pub runs_with_work: u64,
    pub runs_idle: u64,
    pub timer_only_runs: u64,
    pub load_cycles: u64,
    pub idle_cycles: u64,
    pub node_stats: Vec<NodeStats>,
}

impl PipelineStats {
    pub fn print_stats(&self) {
        // `worker_id`/`instance_index` are captured from the runner by stats(), so
        // multi-instance pipelines on one worker remain distinguishable.
        info!(
            "Worker {} pipeline '{}' (instance {}) stopped:",
            self.worker_id, self.pipeline_name, self.instance_index
        );
        info!(
            "  {} packets, {} runs ({} idle, {} timer-only)",
            self.packets_processed.separated_string(),
            self.runs_with_work.separated_string(),
            self.runs_idle.separated_string(),
            self.timer_only_runs.separated_string()
        );
        info!(
            "  {} CPU seconds load, {} CPU seconds idle",
            cpu_seconds(self.load_cycles, self.tsc_frequency),
            cpu_seconds(self.idle_cycles, self.tsc_frequency)
        );

        for node_stat in &self.node_stats {
            node_stat.print_stats(self.tsc_frequency);
        }
    }
}

#[derive(Debug, Clone)]
pub struct NodeStats {
    pub node_id: Arc<NodeId>,
    pub packets_processed: u64,
    pub burst_duration_cycles: Option<u64>,
    pub burst_duration: Option<std::time::Duration>,
    #[cfg(feature = "profiling")]
    pub profiling_cycles: u64,
    #[cfg(feature = "profiling")]
    pub rx_loaded_cycles: Option<u64>,
    #[cfg(feature = "profiling")]
    pub rx_empty_cycles: Option<u64>,
    #[cfg(feature = "profiling")]
    pub rx_replenish_avg_cycles: Option<u64>,
    #[cfg(feature = "profiling")]
    pub rx_replenish_total_cycles: Option<u64>,
    #[cfg(feature = "profiling")]
    pub rx_replenish_calls: Option<u64>,
}

impl NodeStats {
    pub fn print_stats(&self, tsc_frequency: u64) {
        #[cfg(not(feature = "profiling"))]
        let _ = tsc_frequency;

        #[cfg(feature = "profiling")]
        {
            if let Some(cycles_per_packet) =
                self.profiling_cycles.checked_div(self.packets_processed)
            {
                info!(
                    "    Node {:20}: {} cycles/packet ({} total CPU seconds, {} packets)",
                    self.node_id,
                    cycles_per_packet.separated_string(),
                    cpu_seconds(self.profiling_cycles, tsc_frequency),
                    self.packets_processed.separated_string()
                );
            } else {
                info!("    Node {:20}: 0 packets processed", self.node_id);
            }

            // For BatchRxNode, also display loaded vs empty cycles
            if let (Some(loaded), Some(empty)) = (self.rx_loaded_cycles, self.rx_empty_cycles) {
                if let Some(loaded_per_packet) = loaded.checked_div(self.packets_processed) {
                    info!(
                        "      RX loaded runs: {} cycles/packet ({} total CPU seconds)",
                        loaded_per_packet.separated_string(),
                        cpu_seconds(loaded, tsc_frequency)
                    );
                }
                info!(
                    "      RX empty runs: {} total CPU seconds",
                    cpu_seconds(empty, tsc_frequency)
                );
            }

            // For BatchRxNode, also display replenish profiling
            if let Some(replenish_avg) = self.rx_replenish_avg_cycles {
                if let (Some(total), Some(calls)) =
                    (self.rx_replenish_total_cycles, self.rx_replenish_calls)
                {
                    info!(
                        "      RX replenish_fill_queue: {} avg cycles/call ({} total CPU seconds, {} calls)",
                        replenish_avg.separated_string(),
                        cpu_seconds(total, tsc_frequency),
                        calls.separated_string()
                    );
                }
            }
        }
        #[cfg(not(feature = "profiling"))]
        {
            info!(
                "    Node {:20}: {} packets processed",
                self.node_id,
                self.packets_processed.separated_string()
            );
        }
    }
}

fn cpu_seconds(cycles: u64, tsc_frequency: u64) -> String {
    if tsc_frequency == 0 {
        return "0.000".to_string();
    }

    (cycles as f64 / tsc_frequency as f64).separate_with_precision(3)
}

/// One pipeline's collected stop statistics, awaiting all sibling instances.
#[derive(Debug)]
struct PipelineAccumulator {
    /// Number of runner instances that share this pipeline name and must report
    /// before a summary is emitted (computed at build time).
    expected: usize,
    /// Stats reported by each instance as its own queue went idle/stopped.
    collected: Vec<PipelineStats>,
    /// Set once the aggregated summary has been logged, so it prints exactly once.
    logged: bool,
}

impl PipelineAccumulator {
    fn new(expected: usize) -> Self {
        Self {
            expected,
            collected: Vec::with_capacity(expected),
            logged: false,
        }
    }

    fn push(&mut self, stats: PipelineStats) {
        if self.collected.len() < self.expected {
            self.collected.push(stats);
        }
    }

    /// True once every expected instance has reported.
    fn complete(&self) -> bool {
        self.collected.len() >= self.expected
    }
}

/// Aggregates `PipelineStats` across all instances sharing one pipeline name and
/// emits a single, non-concurrent summary log once they have all retired.
///
/// Shared via Arc across worker threads; each instance reports into its named
/// accumulator from the retirement path. Whichever thread observes completion is
/// responsible for logging (guarded by `logged`), so no two workers interleave logs.
#[derive(Default, Clone)]
pub struct PipelineStopAggregator {
    inner: std::sync::Arc<std::sync::Mutex<HashMap<String, PipelineAccumulator>>>,
}

impl PipelineStopAggregator {
    /// Registers a pipeline and how many instances must report before aggregation.
    pub fn register(&self, pipeline_name: String, expected: usize) {
        let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // A rebuild may re-register; reset to the new expectation.
        if expected > 0 {
            inner.insert(pipeline_name, PipelineAccumulator::new(expected));
        }
    }

    /// Reports one instance's stats and, when all instances have reported, logs a
    /// single aggregated summary plus each individual block. Returns true when this
    /// call emitted the log (so callers can avoid double-reporting elsewhere).
    pub fn report(&self, pipeline_name: &str, stats: PipelineStats) -> bool {
        let should_log = {
            let mut inner = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            match inner.get_mut(pipeline_name) {
                Some(acc) => {
                    acc.push(stats);
                    if acc.complete() && !acc.logged {
                        acc.logged = true;
                        let snapshot: Vec<PipelineStats> =
                            std::mem::take(&mut acc.collected).into_iter().collect();
                        drop(inner); // release the lock before logging
                        log_pipeline_aggregate_summary(pipeline_name, &snapshot);
                        true
                    } else {
                        false
                    }
                }
                None => {
                    // No aggregator registered for this name (e.g. a pipeline that was not
                    // pre-counted): fall back to an immediate single-instance summary.
                    drop(inner);
                    stats.print_stats();
                    true
                }
            }
        };
        should_log
    }
}

/// Prints one aggregated summary across all instances of `pipeline_name`, followed by
/// each instance's own statistics block. Grouping per-node stats by node id, sums the
/// counters/cycles so the whole pipeline is summarized once without interleaving.
fn log_pipeline_aggregate_summary(pipeline_name: &str, snapshots: &[PipelineStats]) {
    use std::collections::HashMap as NodeMap;

    let mut total = PipelineAccumulatorTotals::default();
    // node_id.index -> merged per-node stats (grouped across instances).
    let mut nodes_by_index: NodeMap<u32, MergedNode> = NodeMap::new();

    for s in snapshots {
        total.packets_processed += s.packets_processed;
        total.runs_with_work += s.runs_with_work;
        total.runs_idle += s.runs_idle;
        total.timer_only_runs += s.timer_only_runs;
        total.load_cycles += s.load_cycles;
        total.idle_cycles += s.idle_cycles;

        for node in &s.node_stats {
            let entry = nodes_by_index
                .entry(node.node_id.index)
                .or_insert_with(|| MergedNode::from_node(node));
            // Sum across instances; the first instance supplies name/type fields.
            entry.packets_processed += node.packets_processed;
            #[cfg(feature = "profiling")]
            {
                entry.profiling_cycles += node.profiling_cycles;
                entry.rx_loaded_cycles =
                    merge_sum(entry.rx_loaded_cycles, node.rx_loaded_cycles);
                entry.rx_empty_cycles = merge_sum(entry.rx_empty_cycles, node.rx_empty_cycles);
            }
        }
    }

    info!(
        "Pipeline '{}' stopped (aggregated across {} instance(s)):",
        pipeline_name,
        snapshots.len()
    );
    info!(
        "  {} packets, {} runs ({} idle, {} timer-only)",
        total.packets_processed.separated_string(),
        total.runs_with_work.separated_string(),
        total.runs_idle.separated_string(),
        total.timer_only_runs.separated_string()
    );
    info!(
        "  {} CPU seconds load, {} CPU seconds idle",
        cpu_seconds(total.load_cycles, snapshots[0].tsc_frequency),
        cpu_seconds(total.idle_cycles, snapshots[0].tsc_frequency)
    );

    // Per-node aggregated lines (grouped by node id across instances).
    let mut merged: Vec<(u32, MergedNode)> = nodes_by_index.into_iter().collect();
    merged.sort_unstable_by_key(|(index, _)| *index);
    for (_index, node) in &merged {
        #[cfg(feature = "profiling")]
        {
            if let Some(cpp) = node.profiling_cycles.checked_div(node.packets_processed) {
                info!(
                    "    Node {:20}: {} cycles/packet ({} total CPU seconds, {} packets)",
                    node.node_id,
                    cpp.separated_string(),
                    cpu_seconds(node.profiling_cycles, snapshots[0].tsc_frequency),
                    node.packets_processed.separated_string()
                );
            } else {
                info!("    Node {:20}: 0 packets processed", node.node_id);
            }
        }
        #[cfg(not(feature = "profiling"))]
        {
            info!(
                "    Node {:20}: {} packets processed",
                node.node_id,
                node.packets_processed.separated_string()
            );
        }
    }

    // Individual per-instance blocks follow the aggregate.
    for s in snapshots {
        s.print_stats();
    }
}

#[derive(Default)]
struct PipelineAccumulatorTotals {
    packets_processed: u64,
    runs_with_work: u64,
    runs_idle: u64,
    timer_only_runs: u64,
    load_cycles: u64,
    idle_cycles: u64,
}

/// A per-node stats row merged across all instances that ran the same node id.
struct MergedNode {
    node_id: Arc<NodeId>,
    packets_processed: u64,
    #[cfg(feature = "profiling")]
    profiling_cycles: u64,
    #[cfg(feature = "profiling")]
    rx_loaded_cycles: Option<u64>,
    #[cfg(feature = "profiling")]
    rx_empty_cycles: Option<u64>,
}

impl MergedNode {
    fn from_node(node: &NodeStats) -> Self {
        Self {
            node_id: node.node_id.clone(),
            packets_processed: 0,
            #[cfg(feature = "profiling")]
            profiling_cycles: 0,
            #[cfg(feature = "profiling")]
            rx_loaded_cycles: None,
            #[cfg(feature = "profiling")]
            rx_empty_cycles: None,
        }
    }
}

#[cfg(feature = "profiling")]
fn merge_sum(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    Some(match (a, b) {
        (Some(x), Some(y)) => x.saturating_add(y),
        (Some(x), None) | (None, Some(x)) => x,
        (None, None) => 0,
    })
}

/// Spawn multiple pipeline runners for a worker
///
/// When a worker has multiple pipelines assigned, this spawns them all
/// and runs them cooperatively (round-robin style) on the same core.
///
/// # Returns
/// JoinHandle that resolves to aggregated statistics
pub struct WorkerPipelineSpawnConfig {
    pub core_id: CoreId,
    pub turbo: bool,
    pub frame_registry: wabrix_base::frame_registry::FrameRegistry,
    pub shutdown: Arc<AtomicBool>,
    pub workers_completed: Arc<AtomicUsize>,
    pub tsc_frequency: u64,
    pub is_one_shot: bool,
    pub control_rx: Option<Receiver<Arc<ControlEvent>>>,
    pub control_senders: Vec<crossbeam_channel::Sender<Arc<ControlEvent>>>,
    /// Aggregates stop statistics across all instances of each pipeline; shared
    /// among every worker so a single non-concurrent summary is emitted.
    pub pipeline_stop_aggregator: PipelineStopAggregator,
    /// Shared Wasm background workers started before packet workers.
    #[cfg(feature = "wasm")]
    pub wasm_reload_service: WasmReloadService,
}

pub fn spawn_worker_pipelines(
    mut runners: Vec<PipelineRunner>,
    config: WorkerPipelineSpawnConfig,
) -> tokio::task::JoinHandle<Result<Vec<PipelineStats>, String>> {
    let WorkerPipelineSpawnConfig {
        core_id,
        turbo,
        mut frame_registry,
        shutdown,
        workers_completed,
        tsc_frequency: tsc_freq,
        is_one_shot,
        mut control_rx,
        control_senders,
        pipeline_stop_aggregator,
        #[cfg(feature = "wasm")]
        wasm_reload_service,
    } = config;

    #[cfg(feature = "wasm")]
    for runner in &mut runners {
        runner
            .wasm_reload_controller
            .set_service(wasm_reload_service.clone(), &runner.nodes);
    }

    // Capture the TSC start timestamp
    let tsc_start = rdtsc();
    tokio::task::spawn_blocking(move || {
        // Manually construct the core ID and force the thread onto it
        let core = core_affinity::CoreId { id: core_id.id };

        if core_affinity::set_for_current(core) {
            println!("Successfully pinned worker to isolated core {}", core_id.id);
        } else {
            eprintln!(
                "Failed to pin to core {}. Are you running with sudo?",
                core_id.id
            );
        }

        if turbo {
            if let Err(error) = wabrix_base::system::enable_cpu_turbo(core_id.id) {
                log::warn!(
                    "Worker CPU {} requested turbo, but its frequency limits could not be restored: {}",
                    core_id.id,
                    error
                );
            }
        } else if let Err(error) = wabrix_base::system::lock_cpu_frequency_at_base(core_id.id) {
            log::warn!(
                "Worker CPU {} uses the default turbo=false policy, but its frequency could not be locked at base: {}",
                core_id.id,
                error
            );
        }

        let worker_id = if !runners.is_empty() {
            runners[0].worker_id()
        } else {
            0
        };

        // Use a real-time FIFO policy after pinning the worker. The policy is
        // applied to this worker thread only; lack of CAP_SYS_NICE/root
        // privileges is reported but does not prevent the data plane starting.
        set_worker_fifo_scheduling(worker_id);

        let tid = unsafe { libc::syscall(libc::SYS_gettid) };

        info!(
            "Worker {} with {} pipelines is running with OS TID {} on core {}",
            worker_id,
            runners.len(),
            tid,
            core_id.id
        );

        // Set the worker's frame registry in thread-local storage
        // This allows all XSocketRx/Tx in this worker to access the registry
        set_worker_frame_registry(&mut frame_registry as *mut _);

        // Set the TSC frequency and start timestamp for timing measurements
        set_tsc_frequency(tsc_freq, tsc_start);

        // Prepare all nodes for startup
        for runner in &mut runners {
            let _ = runner.prepare_nodes();
            log::debug!(
                "Pipeline '{}': full_batch_count: {}",
                runner.name(),
                runner.full_batch_count
            );
        }

        // Note: The actual fill happens on first receive_into_batch call
        // We just log here for visibility

        let mut iteration_count = 0u64;

        log::trace!("Worker {} entering main execution loop", worker_id);

        let num_pipelines = runners.len();

        // State trackers for adaptive polling
        // idle_streaks tracks how many times consecutively a pipeline returned 0
        let mut idle_streaks = vec![0u32; num_pipelines];
        // skip_counters tracks how many loop iterations we should skip this pipeline
        let mut skip_counters = vec![0u32; num_pipelines];
        // Tracks pipelines that have been stopped on request and retired from scheduling.
        // Their stats are logged once at the moment of stop and not again at shutdown.
        let mut retired = vec![false; num_pipelines];
        // The maximum number of consecutive loops to skip a dead pipeline.
        // 32 means we check the veth at least once every 32 physical loops.
        const MAX_SKIP_PENALTY: u32 = 512;
        // How many times to greedily re-run a busy pipeline before yielding
        const MAX_CONSECUTIVE_BURSTS: u32 = 8;

        loop {
            // 1. Check shutdown signal
            if shutdown.load(Ordering::Acquire) {
                debug!(
                    "Worker {} received shutdown signal after {} iterations",
                    worker_id, iteration_count
                );
                break;
            }

            // 2. ONLY shut down automatically if we are in one-shot mode (ipblower)
            if is_one_shot {
                // Check if all generators in this worker are finished
                let mut any_generator = false;
                let mut all_generators_finished = true;
                for runner in &runners {
                    if runner.has_generator() {
                        any_generator = true;
                        if !runner.has_all_finished_generators() {
                            all_generators_finished = false;
                            break;
                        }
                    }
                }

                if any_generator
                    && all_generators_finished
                    && runners.iter().all(|runner| runner.retry_node.is_none())
                {
                    debug!(
                        "Worker {}: All PacketGenerators finished, worker shutting down",
                        worker_id
                    );
                    break;
                }
            }

            // 2. Frame returns are drained by BatchRxNode's throttled/low-free
            // reclaim and by the greedy-drain path below. Do not drain the
            // cross-thread return queue unconditionally on every idle spin.
            //
            // 3. Adaptive Execution of pipelines
            if let Some(rx) = &mut control_rx {
                while let Ok(event) = rx.try_recv() {
                    for control_tx in &control_senders {
                        let _ = control_tx.try_send(event.clone());
                    }
                }
            }

            for i in 0..num_pipelines {
                // Pipelines stopped on request are retired and no longer scheduled.
                if retired[i] {
                    continue;
                }
                // A stop requested during the previous iteration (a StopPipeline control
                // event is drained inside run_iteration) retires this runner: log its stats
                // exactly once, then skip scheduling it thereafter.
                if runners[i].stop_requested() {
                    let stats = runners[i].stats();
                    // Report into the shared per-pipeline aggregator. When all instances of
                    // this logical pipeline have retired, one aggregated summary plus each
                    // individual block is logged exactly once (non-concurrently).
                    let name = stats.pipeline_name.clone();
                    if !pipeline_stop_aggregator.report(&name, stats) {
                        // The aggregator will emit the combined log later; nothing else to do.
                    }

                    // This pipeline instance has fully stopped: flush the final plugin
                    // counters into telemetry first (a retired runner is never scheduled
                    // again, so it will not service another force-sync tick), then deactivate
                    // its Wasm telemetry so the control plane stops broadcasting stale
                    // counters (e.g. max-delay) after the run ends.
                    #[cfg(feature = "wasm")]
                    for node in &mut runners[i].nodes {
                        let any_mut = &mut **node as &mut dyn std::any::Any;
                        if let Some(engine) = any_mut.downcast_mut::<WasmEngine>() {
                            engine.flush_plugin_telemetry();
                            engine.set_telemetry_active(false);
                        }
                    }

                    retired[i] = true;
                    continue;
                }
                // If this pipeline is being penalized for being empty, skip it
                if !runners[i].has_timer_nodes() && skip_counters[i] > 0 {
                    skip_counters[i] -= 1;
                    continue;
                }

                // Run the iteration and see how much work it did
                let (packets_processed, _, timer_work_done) = runners[i].run_iteration();
                let mut packets_processed = packets_processed as usize;

                if packets_processed > 0 || timer_work_done {
                    // TRAFFIC DETECTED! Reset all penalties.
                    idle_streaks[i] = 0;
                    skip_counters[i] = 0;

                    // GREEDY DRAIN: If it pulled a FULL batch, there is likely more traffic
                    // waiting in the NIC ring right now. Don't wait for the next loop!
                    // Keep draining it to prevent hardware drops.

                    let mut bursts = 1;

                    while packets_processed == runners[i].full_batch_count
                        && bursts < MAX_CONSECUTIVE_BURSTS
                    {
                        // CRITICAL: Empty the return channel so we don't deadlock!
                        frame_registry.process_returns();
                        let (next_packets, _, _) = runners[i].run_iteration();
                        packets_processed = next_packets as usize;
                        bursts += 1;
                    }
                } else if runners[i].has_timer_nodes() {
                    // A timer that is not due yet is not an idle pipeline.
                    // Keep it eligible so the next deadline is observed without
                    // exponential scheduling jitter.
                    idle_streaks[i] = 0;
                    skip_counters[i] = 0;
                    std::hint::spin_loop();
                } else {
                    // PIPELINE IS EMPTY. Apply exponential backoff.
                    // 1st empty -> skip 1 loop. 2nd empty -> skip 2 loops. 3rd -> skip 4...
                    idle_streaks[i] += 1;

                    // Calculate penalty (powers of 2), capped at MAX_SKIP_PENALTY
                    let penalty = 1 << std::cmp::min(idle_streaks[i], 9); // 1, 2, 4, 8, 16, 32, ...
                    skip_counters[i] = std::cmp::min(penalty, MAX_SKIP_PENALTY);
                }
            }
            /*
                        // =======================================================
                        // GLOBAL CPU BACKOFF
                        // =======================================================
                        if work_done_this_tick {
                            global_idle_spins = 0;
                        } else {
                            global_idle_spins += 1;

                            if global_idle_spins < 1000 {
                                // Phase 1: Pause the CPU pipeline (nanoseconds).
                                // Drops thermal load without losing thread context.
                                std::hint::spin_loop();
                            } else {
                                // Phase 2: Deep idle (microseconds).
                                // The whole core is dead. Yield to Linux.
                                std::thread::yield_now();
                            }
                        }
            */
            iteration_count += 1;
        }

        // Collect final statistics. Pipelines retired on request already had their
        // stats logged at the moment of stop, so they are excluded here to avoid
        // double-logging them again in main.rs's shutdown summary.
        let stats: Vec<PipelineStats> = runners
            .iter_mut()
            .enumerate()
            .filter(|(i, _)| !retired[*i])
            .map(|(_, r)| r.stats())
            .collect();

        log::trace!(
            "Worker {} stopped after {} iterations",
            worker_id,
            iteration_count
        );

        // CRITICAL SHUTDOWN SEQUENCE:
        // 1. Clear thread-local pointer FIRST to prevent any remaining operations from using it
        log::trace!(
            "Worker {}: Clearing thread-local frame registry pointer",
            worker_id
        );
        set_worker_frame_registry(std::ptr::null_mut());

        // 2. Drop runners (and their nodes/sockets) - they can no longer access frame_registry
        log::debug!("Worker {}: Dropping pipeline runners", worker_id);
        drop(runners);

        // ==========================================================
        // 🚨 YIELD TO LINUX KERNEL 🚨
        // It gives the Mellanox/Intel driver's asynchronous background workqueue
        // enough time to execute xsk_destruct() and physically detach the hardware
        // pool before we destroy the memory it relies on.
        // ==========================================================
        std::thread::sleep(std::time::Duration::from_millis(50));

        // 3. Finally drop the frame registry safely
        log::debug!("Worker {}: Dropping frame registry", worker_id);
        drop(frame_registry);

        // spawn_blocking uses a reusable thread pool. Do not let a future
        // unrelated blocking task inherit this worker's real-time policy.
        restore_worker_scheduling(worker_id);

        // 4. Increment the workers completed counter (all workers increment, not just generator workers)
        workers_completed.fetch_add(1, Ordering::SeqCst);

        info!("Worker {}: Shutdown complete", worker_id);
        Ok(stats)
    })
}


#[cfg(test)]
mod stop_aggregator_tests {
    use super::*;

    fn stats(worker_id: usize, instance_index: u32, packets: u64) -> PipelineStats {
        // Single-node fixture; build the vec directly to satisfy clippy.
        let node_stats = vec![NodeStats {
            node_id: Arc::new(NodeId::new(0, "rx".to_string())),
            packets_processed: packets,
            burst_duration_cycles: None,
            burst_duration: None,
            #[cfg(feature = "profiling")]
            profiling_cycles: packets * 100,
            #[cfg(feature = "profiling")]
            rx_loaded_cycles: Some(packets),
            #[cfg(feature = "profiling")]
            rx_empty_cycles: Some(0),
            #[cfg(feature = "profiling")]
            rx_replenish_avg_cycles: None,
            #[cfg(feature = "profiling")]
            rx_replenish_total_cycles: None,
            #[cfg(feature = "profiling")]
            rx_replenish_calls: None,
        }];
        PipelineStats {
            worker_id,
            instance_index,
            pipeline_name: "pipe_a".to_string(),
            tsc_frequency: 3_000_000_000,
            packets_processed: packets,
            runs_with_work: packets / 64 + 1,
            runs_idle: 0,
            timer_only_runs: 0,
            load_cycles: packets * 10,
            idle_cycles: 5,
            node_stats,
        }
    }

    #[test]
    fn aggregation_logs_exactly_once_when_all_instances_report() {
        let agg = PipelineStopAggregator::default();
        // Two instances share this pipeline name.
        agg.register("pipe_a".to_string(), 2);

        // First instance: not complete, returns false (no log yet).
        assert!(!agg.report("pipe_a", stats(0, 0, 100)));
        // Second instance completes the set -> logs and returns true.
        assert!(agg.report("pipe_a", stats(1, 1, 50)));

        // A third report after completion does nothing (already logged).
        assert!(!agg.report("pipe_a", stats(0, 2, 10)));
    }

    #[test]
    fn unregistered_pipeline_falls_back_to_immediate_log() {
        let agg = PipelineStopAggregator::default();
        // No registration: report falls back to immediate per-instance print.
        assert!(agg.report("unregistered", stats(0, 3, 7)));
    }

    #[test]
    fn register_with_zero_or_one_expected_is_inert() {
        let agg = PipelineStopAggregator::default();
        // Single instance -> report should complete on first call (returns true).
        agg.register("solo".to_string(), 1);
        assert!(agg.report("solo", stats(0, 4, 9)));
    }
}
