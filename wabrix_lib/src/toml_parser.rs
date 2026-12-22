// src/config/mod.rs
use crate::config::hot_config::NodeDynamicState;
use crate::nodes::{
    metadata_use_for_node, MetadataAccess, MetadataFieldType, MetadataUse, RX_TIMESTAMP_ARG,
};
use crate::system_builder::SystemBuilder;
use crate::xsocket::XdpSocketConfig;
use anyhow::{anyhow, Result};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use ts_rs::TS;
use wabrix_api::helpers::parse_suffixed_number;
use wabrix_api::{
    MetadataFieldBinding, MetadataOffsetU16, MetadataOffsetU32, MetadataOffsetU64,
    MetadataOffsetU8, MetadataU16Binding, MetadataU32Binding, MetadataU64Binding,
    MetadataU8Binding, METADATA_CACHE_PAYLOAD_OFFSET_IN_PDU_CORE, METADATA_CACHE_PAYLOAD_SIZE,
};
use wabrix_base::frame_registry::MAX_UMEM;
use wabrix_base::node_instance_id::NodeInstanceId;
use wabrix_base::RuntimeUmemConfig;

const NAPI_POLL_TIMEOUT_NS_LIMIT: u64 = 1_000_000_000;
const CONFIG_SCHEMA_VERSION: u32 = 1;

fn is_environment_variable_start(ch: char) -> bool {
    ch == '_' || ch.is_ascii_alphabetic()
}

fn is_environment_variable_continue(ch: char) -> bool {
    is_environment_variable_start(ch) || ch.is_ascii_digit()
}

/// Expands `$NAME` and `${NAME}` references without invoking a shell.
fn expand_environment_variables(value: &str) -> Result<String> {
    let chars: Vec<char> = value.chars().collect();
    let mut expanded = String::with_capacity(value.len());
    let mut index = 0;

    while index < chars.len() {
        if chars[index] != '$' {
            expanded.push(chars[index]);
            index += 1;
            continue;
        }

        let variable_start = index + 1;
        if chars.get(variable_start) == Some(&'{') {
            let name_start = variable_start + 1;
            let mut name_end = name_start;
            while name_end < chars.len() && is_environment_variable_continue(chars[name_end]) {
                name_end += 1;
            }
            if name_end == name_start || chars.get(name_end) != Some(&'}') {
                return Err(anyhow!(
                    "invalid environment variable reference in path `{value}`; use `$NAME` or `${{NAME}}`"
                ));
            }

            let name: String = chars[name_start..name_end].iter().collect();
            let replacement = std::env::var(&name).map_err(|error| {
                anyhow!("environment variable `${name}` in path `{value}` is unavailable: {error}")
            })?;
            expanded.push_str(&replacement);
            index = name_end + 1;
        } else if chars
            .get(variable_start)
            .copied()
            .is_some_and(is_environment_variable_start)
        {
            let mut name_end = variable_start + 1;
            while name_end < chars.len() && is_environment_variable_continue(chars[name_end]) {
                name_end += 1;
            }

            let name: String = chars[variable_start..name_end].iter().collect();
            let replacement = std::env::var(&name).map_err(|error| {
                anyhow!("environment variable `${name}` in path `{value}` is unavailable: {error}")
            })?;
            expanded.push_str(&replacement);
            index = name_end;
        } else {
            expanded.push('$');
            index += 1;
        }
    }

    Ok(expanded)
}

fn expand_file_path_args(args: &mut HashMap<String, String>, context: &str) -> Result<()> {
    for (key, value) in args {
        if key.ends_with("_file_path") {
            *value = expand_environment_variables(value)
                .map_err(|error| anyhow!("failed to expand `{context}.{key}`: {error}"))?;
        }
    }
    Ok(())
}

fn check_interface_exists(name: &str) -> Result<()> {
    #[cfg(test)]
    {
        // Unit tests validate configuration relationships without depending on
        // host NICs or netlink permissions.
        let _ = name;
        Ok(())
    }

    #[cfg(not(test))]
    {
        let output = std::process::Command::new("ip")
            .args(["link", "show", name])
            .output()
            .map_err(|error| anyhow!("Failed to check interface existence: {error}"))?;

        if !output.status.success() {
            return Err(anyhow!(
                "Interface '{name}' defined in ifaces array does not exist on the system"
            ));
        }
        Ok(())
    }
}

fn keyed_records_to_array(
    table: &mut toml::map::Map<String, toml::Value>,
    collection: &str,
    identity: &str,
    numeric_key: bool,
) -> Result<()> {
    let Some(value) = table.remove(collection) else {
        return Ok(());
    };
    let toml::Value::Table(records) = value else {
        return Err(anyhow!(
            "`{collection}` must be a table keyed by `{identity}`"
        ));
    };

    let mut values = Vec::with_capacity(records.len());
    for (key, mut record) in records {
        let fields = record
            .as_table_mut()
            .ok_or_else(|| anyhow!("`{collection}.{key}` must be a table"))?;
        if fields.contains_key(identity) {
            return Err(anyhow!(
                "`{collection}.{key}` must not repeat its `{identity}` key"
            ));
        }
        let identity_value = if numeric_key {
            let id = key.parse::<i64>().map_err(|_| {
                anyhow!("`{collection}` key `{key}` must be a non-negative integer")
            })?;
            if id < 0 {
                return Err(anyhow!(
                    "`{collection}` key `{key}` must be a non-negative integer"
                ));
            }
            toml::Value::Integer(id)
        } else {
            toml::Value::String(key)
        };
        fields.insert(identity.to_string(), identity_value);
        values.push(record);
    }
    table.insert(collection.to_string(), toml::Value::Array(values));
    Ok(())
}

fn array_records_to_keyed_table(
    table: &mut toml::map::Map<String, toml::Value>,
    collection: &str,
    identity: &str,
    numeric_key: bool,
) -> Result<()> {
    let Some(value) = table.remove(collection) else {
        return Ok(());
    };
    let toml::Value::Array(records) = value else {
        return Err(anyhow!(
            "internal `{collection}` configuration is not an array"
        ));
    };

    let mut keyed = toml::map::Map::new();
    for mut record in records {
        let fields = record
            .as_table_mut()
            .ok_or_else(|| anyhow!("internal `{collection}` entry is not a table"))?;
        let identity_value = fields
            .remove(identity)
            .ok_or_else(|| anyhow!("internal `{collection}` entry has no `{identity}`"))?;
        let key = if numeric_key {
            identity_value
                .as_integer()
                .filter(|id| *id >= 0)
                .map(|id| id.to_string())
                .ok_or_else(|| {
                    anyhow!("internal `{collection}.{identity}` is not a non-negative integer")
                })?
        } else {
            identity_value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| anyhow!("internal `{collection}.{identity}` is not a string"))?
        };
        if keyed.insert(key.clone(), record).is_some() {
            return Err(anyhow!("duplicate `{collection}` key `{key}`"));
        }
    }
    table.insert(collection.to_string(), toml::Value::Table(keyed));
    Ok(())
}

fn normalize_keyed_toml(value: &mut toml::Value) -> Result<()> {
    let root = value
        .as_table_mut()
        .ok_or_else(|| anyhow!("configuration root must be a TOML table"))?;
    if let Some(wabrix) = root.get_mut("wabrix") {
        let wabrix = wabrix
            .as_table_mut()
            .ok_or_else(|| anyhow!("`wabrix` must be a TOML table"))?;
        keyed_records_to_array(wabrix, "ifaces", "name", false)?;
        keyed_records_to_array(wabrix, "umem", "id", true)?;
        keyed_records_to_array(wabrix, "workers", "id", true)?;
        normalize_worker_partitions(wabrix)?;
    }
    keyed_records_to_array(root, "pipelines", "name", false)?;
    normalize_pipeline_nodes(root)?;
    Ok(())
}

fn normalize_worker_partitions(wabrix: &mut toml::map::Map<String, toml::Value>) -> Result<()> {
    let Some(workers) = wabrix.get_mut("workers") else {
        return Ok(());
    };
    let workers = workers
        .as_array_mut()
        .ok_or_else(|| anyhow!("internal `workers` collection is not an array"))?;
    for (index, worker) in workers.iter_mut().enumerate() {
        let worker = worker
            .as_table_mut()
            .ok_or_else(|| anyhow!("`workers` entry {index} must be a table"))?;
        keyed_records_to_array(worker, "partitions", "umem", true)?;
    }
    Ok(())
}

fn partition_requests_to_keyed_table(
    worker: &mut toml::map::Map<String, toml::Value>,
) -> Result<()> {
    let Some(value) = worker.remove("partitions") else {
        return Ok(());
    };
    let toml::Value::Array(requests) = value else {
        return Err(anyhow!(
            "internal `partitions` configuration is not an array"
        ));
    };

    let mut keyed: toml::map::Map<String, toml::Value> = toml::map::Map::new();
    for mut request in requests {
        let fields = request
            .as_table_mut()
            .ok_or_else(|| anyhow!("internal `partitions` entry is not a table"))?;
        let umem = fields
            .remove("umem")
            .and_then(|value| value.as_integer())
            .filter(|id| *id >= 0)
            .ok_or_else(|| anyhow!("internal `partitions.umem` is not a non-negative integer"))?;
        let key = umem.to_string();
        if let Some(existing) = keyed.get_mut(&key) {
            let existing_fields = existing
                .as_table_mut()
                .ok_or_else(|| anyhow!("internal `partitions.{key}` entry is not a table"))?;
            let existing_count = existing_fields
                .get("count")
                .and_then(toml::Value::as_integer)
                .ok_or_else(|| anyhow!("internal `partitions.{key}.count` is not an integer"))?;
            let request_count = fields
                .remove("count")
                .and_then(|value| value.as_integer())
                .ok_or_else(|| anyhow!("internal `partitions.count` is not an integer"))?;
            let combined_count = existing_count
                .checked_add(request_count)
                .ok_or_else(|| anyhow!("combined partition count for UMEM {key} overflows"))?;
            existing_fields.insert("count".to_string(), toml::Value::Integer(combined_count));
        } else {
            keyed.insert(key, request);
        }
    }
    worker.insert("partitions".to_string(), toml::Value::Table(keyed));
    Ok(())
}

fn normalize_pipeline_nodes(root: &mut toml::map::Map<String, toml::Value>) -> Result<()> {
    let Some(pipelines) = root.get_mut("pipelines") else {
        return Ok(());
    };
    let pipelines = pipelines
        .as_array_mut()
        .ok_or_else(|| anyhow!("internal `pipelines` collection is not an array"))?;
    for (index, pipeline) in pipelines.iter_mut().enumerate() {
        let pipeline = pipeline
            .as_table_mut()
            .ok_or_else(|| anyhow!("`pipelines` entry {index} must be a table"))?;
        keyed_records_to_array(pipeline, "nodes", "id", false)?;
        if let Some(nodes) = pipeline
            .get_mut("nodes")
            .and_then(toml::Value::as_array_mut)
        {
            for (node_index, node) in nodes.iter_mut().enumerate() {
                let node = node.as_table_mut().ok_or_else(|| {
                    anyhow!("`pipelines` entry {index} node {node_index} must be a table")
                })?;
                keyed_records_to_array(node, "metadata", "key", false)?;
            }
        }
    }
    Ok(())
}

fn keyed_toml_value(mut value: toml::Value) -> Result<toml::Value> {
    let root = value
        .as_table_mut()
        .ok_or_else(|| anyhow!("internal configuration root is not a table"))?;
    if let Some(wabrix) = root.get_mut("wabrix") {
        let wabrix = wabrix
            .as_table_mut()
            .ok_or_else(|| anyhow!("internal `wabrix` configuration is not a table"))?;
        array_records_to_keyed_table(wabrix, "ifaces", "name", false)?;
        array_records_to_keyed_table(wabrix, "umem", "id", true)?;
        let workers = wabrix
            .get_mut("workers")
            .ok_or_else(|| anyhow!("internal `wabrix` configuration has no `workers`"))?;
        let workers = workers
            .as_array_mut()
            .ok_or_else(|| anyhow!("internal `workers` configuration is not an array"))?;
        for (index, worker) in workers.iter_mut().enumerate() {
            let worker = worker
                .as_table_mut()
                .ok_or_else(|| anyhow!("internal `workers` entry {index} is not a table"))?;
            partition_requests_to_keyed_table(worker)?;
        }
        array_records_to_keyed_table(wabrix, "workers", "id", true)?;
    }
    let pipelines = root
        .get_mut("pipelines")
        .ok_or_else(|| anyhow!("internal configuration has no `pipelines` collection"))?;
    let pipelines = pipelines
        .as_array_mut()
        .ok_or_else(|| anyhow!("internal `pipelines` collection is not an array"))?;
    for (index, pipeline) in pipelines.iter_mut().enumerate() {
        let pipeline = pipeline
            .as_table_mut()
            .ok_or_else(|| anyhow!("internal `pipelines` entry {index} is not a table"))?;
        if let Some(nodes) = pipeline
            .get_mut("nodes")
            .and_then(toml::Value::as_array_mut)
        {
            for (node_index, node) in nodes.iter_mut().enumerate() {
                let node = node.as_table_mut().ok_or_else(|| {
                    anyhow!("internal `pipelines` entry {index} node {node_index} is not a table")
                })?;
                array_records_to_keyed_table(node, "metadata", "key", false)?;
            }
        }
        array_records_to_keyed_table(pipeline, "nodes", "id", false)?;
    }
    array_records_to_keyed_table(root, "pipelines", "name", false)?;
    Ok(value)
}

/// Persisted position of a single graph node, stored under [layout] in wabrix.toml.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SavedPosition {
    pub x: f32,
    pub y: f32,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[ts(export_to = "WabricksConfig.ts")] // This "activates" the environment variable path
#[serde(deny_unknown_fields)]
pub struct WabricksConfig {
    pub schema_version: u32,
    pub wabrix: WabricksSection,
    #[serde(default)]
    pub pipelines: Vec<PipelineConfig>,
    /// UI layout positions — written by the frontend, ignored by the dataplane.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[ts(skip)]
    pub layout: HashMap<String, SavedPosition>,
}

impl Default for WabricksConfig {
    fn default() -> Self {
        Self {
            schema_version: CONFIG_SCHEMA_VERSION,
            wabrix: WabricksSection::default(),
            pipelines: Vec::new(),
            layout: HashMap::new(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct WabricksSection {
    #[serde(default = "default_ifaces")]
    pub ifaces: Vec<InterfaceConfig>,
    #[serde(default = "default_umem_configs")]
    pub umem: Vec<UmemConfig>,
    #[serde(default = "default_xsk_mappings")]
    pub xsk: Vec<XskMapping>,
    #[serde(default = "default_workers")]
    pub workers: Vec<WorkerConfig>,
}

// Implement standard Default trait for the section to keep the logic clean
impl Default for WabricksSection {
    fn default() -> Self {
        Self {
            // Map each field to its respective default function
            ifaces: default_ifaces(),
            umem: default_umem_configs(),
            xsk: default_xsk_mappings(),
            workers: default_workers(),
        }
    }
}

/// Provides the default worker configuration
fn default_workers() -> Vec<WorkerConfig> {
    vec![WorkerConfig {
        id: 0,
        core: 0,
        partitions: vec![PartitionRequest { umem: 0, count: 1 }],
        turbo: false,
    }]
}

// Provides the default hardware interface configuration
fn default_ifaces() -> Vec<InterfaceConfig> {
    vec![InterfaceConfig {
        name: "lo".to_string(),
        rxd: None,
        txd: None,
        irq_core: None,
        r#type: None,
        namespace: None,
        peer: None,
        mac_if: None,
        ipnet: None,
        master: None,
        checksum_offload: None,
        rx_timestamp: false,
        napi: None,
        serving_worker_cores: Vec::new(),
    }]
}
fn default_umem_configs() -> Vec<UmemConfig> {
    // Return a default vector, perhaps with one standard 4KB-frame Umem
    vec![UmemConfig {
        id: 0,
        frame_size: 2048,
        frame_count: 65536,
        fq_size: 8192,
        cq_size: 8192,
        head_room: 128,
        partitions: 1,
    }]
}

fn default_hugepage_size_bytes() -> Result<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo")
        .map_err(|error| anyhow!("could not read /proc/meminfo for HugeTLB page size: {error}"))?;
    meminfo
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name != "Hugepagesize" {
                return None;
            }

            let mut fields = value.split_whitespace();
            let size_kib = fields.next()?.parse::<u64>().ok()?;
            if fields.next()? != "kB" {
                return None;
            }
            size_kib.checked_mul(1024)
        })
        .filter(|size| *size > 0)
        .ok_or_else(|| anyhow!("could not parse Hugepagesize from /proc/meminfo"))
}

fn gcd_u64(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left
}

fn default_xsk_mappings() -> Vec<XskMapping> {
    vec![XskMapping {
        iface: "lo".to_string(),
        queues: vec![0],
        umem: 0,
        rxq_size: 8192,
        txq_size: 8192,
        zerocopy: true,
        xdp_mode: default_xdp_mode(),
        poll_mode: default_poll_mode(),
        tx_service: TxService::default(),
        tx_inflight_limit: None,
        napi_poll_timeout_ns: default_napi_poll_timeout_ns(),
        busy_poll_ns: default_busy_poll_ns(),
        busy_poll_budget: default_busy_poll_budget(),
    }]
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct InterfaceConfig {
    pub name: String,
    #[serde(default)]
    pub rxd: Option<u32>,
    #[serde(default)]
    pub txd: Option<u32>,
    #[serde(default)]
    pub irq_core: Option<usize>,
    #[serde(default)]
    pub r#type: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub peer: Option<String>,
    #[serde(default)]
    pub mac_if: Option<String>,
    #[serde(default)]
    pub ipnet: Option<String>,
    #[serde(default)]
    pub master: Option<String>,
    /// Whether to enable TX checksum offload on this interface.
    /// Defaults to false. For veth interfaces the ethtool command targets the peer interface.
    #[serde(default)]
    pub checksum_offload: Option<bool>,
    /// Enable hardware RX timestamps through XDP metadata for this interface.
    #[serde(default)]
    pub rx_timestamp: bool,
    /// Interface-wide Linux NAPI busy-poll settings.
    #[serde(default)]
    pub napi: Option<NapiConfig>,
    /// Worker cores that serve this interface (for IRQ affinity in napi_busy_poll mode).
    /// Populated by the TOML parser based on pipeline node configurations.
    #[serde(skip)]
    pub serving_worker_cores: Vec<usize>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct NapiConfig {
    /// Interface GRO flush timeout, in nanoseconds.
    #[serde(default = "default_flush_timeout_ns")]
    pub flush_timeout_ns: u64,
    /// Number of deferred hard IRQs while NAPI busy polling is active.
    #[serde(default = "default_defer_irqs")]
    pub defer_irqs: u32,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct UmemConfig {
    /// umem_group_id
    pub id: usize,
    pub frame_size: u32,
    ///frame_count is per Umem group.
    pub frame_count: u32,
    pub fq_size: u32,
    pub cq_size: u32,
    pub head_room: u32,
    #[serde(default = "default_partitions")]
    pub partitions: u32,
}

fn default_partitions() -> u32 {
    1
}

/// Kernel entry point used to service TX in NAPI busy-poll mode.
#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, TS)]
#[serde(rename_all = "snake_case")]
pub enum TxService {
    #[default]
    Sendto,
    Poll,
}

impl std::fmt::Display for TxService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Sendto => "sendto",
            Self::Poll => "poll",
        })
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct XskMapping {
    pub iface: String,
    pub queues: Vec<u32>,
    pub umem: usize,
    pub rxq_size: u32,
    pub txq_size: u32,
    pub zerocopy: bool,
    /// XDP mode: "native" (driver), "skb" (generic), or "auto" (default: auto-detect based on interface type)
    #[serde(default = "default_xdp_mode")]
    pub xdp_mode: String,
    /// RX polling mode: "userspace_ring_spin" (default) or "napi_busy_poll".
    #[serde(default = "default_poll_mode")]
    pub poll_mode: String,
    /// NAPI TX service method: "sendto" (default) or "poll".
    #[serde(default)]
    pub tx_service: TxService,
    /// Optional fixed cap on submitted-but-uncompleted TX frames in NAPI mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_inflight_limit: Option<u32>,
    /// Userspace RX/TX poll timeout, in nanoseconds (TX only for tx_service=poll).
    #[serde(default = "default_napi_poll_timeout_ns")]
    pub napi_poll_timeout_ns: u64,
    /// Per-socket NAPI busy-poll timeout, in nanoseconds.
    #[serde(default = "default_busy_poll_ns")]
    pub busy_poll_ns: u64,
    /// Maximum number of packets processed per NAPI busy-poll cycle.
    #[serde(default = "default_busy_poll_budget")]
    pub busy_poll_budget: i32,
}

fn default_xdp_mode() -> String {
    "auto".to_string()
}

fn default_poll_mode() -> String {
    "userspace_ring_spin".to_string()
}

/// Records a worker's core in the serving-core set for an interface if it is not
/// already present.
fn push_worker_core(
    config: &WabricksConfig,
    map: &mut HashMap<String, Vec<usize>>,
    iface: String,
    worker_id: usize,
) {
    let Some(worker) = config.wabrix.workers.iter().find(|w| w.id == worker_id) else {
        return;
    };
    let entry = map.entry(iface).or_default();
    if !entry.contains(&worker.core) {
        entry.push(worker.core);
    }
}

fn default_busy_poll_ns() -> u64 {
    20_000
}

fn default_napi_poll_timeout_ns() -> u64 {
    20_000
}

fn default_busy_poll_budget() -> i32 {
    64
}

fn default_flush_timeout_ns() -> u64 {
    0
}

fn default_defer_irqs() -> u32 {
    0
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct PartitionRequest {
    /// umem_group_id
    pub umem: usize,
    pub count: usize,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    pub id: usize,
    pub core: usize,
    #[serde(default)]
    pub partitions: Vec<PartitionRequest>,
    /// Defaults to false, which locks the worker to base frequency.
    #[serde(default)]
    pub turbo: bool,
}

fn default_poll_frequency() -> u64 {
    1000
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum PipelineLifecycle {
    Running {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delay_ms: Option<u64>,
    },
    Paused,
    Stopping,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    pub name: String,
    pub workers: Vec<usize>,
    pub nodes: Vec<NodeConfig>,
    #[serde(default = "default_poll_frequency")]
    pub poll_frequency: u64,
    // * Target operational state of the pipeline
    // * Parsed from TOML, falls back to None if omitted
    #[serde(rename = "desired_state", default)]
    pub lifecycle_state: Option<PipelineLifecycle>,
}

fn deserialize_args<'de, D>(deserializer: D) -> Result<HashMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct ArgsVisitor;

    impl<'de> Visitor<'de> for ArgsVisitor {
        type Value = HashMap<String, String>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a map with string keys and string or primitive values")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut result = HashMap::new();
            while let Some(key) = map.next_key::<String>()? {
                let value = map.next_value::<toml::Value>()?;
                let s = match value {
                    toml::Value::String(s) => s,
                    toml::Value::Integer(i) => i.to_string(),
                    toml::Value::Float(f) => f.to_string(),
                    toml::Value::Boolean(b) => b.to_string(),
                    toml::Value::Array(values) => {
                        let values = values
                            .into_iter()
                            .map(|value| match value {
                                toml::Value::String(s) => Ok(s),
                                toml::Value::Integer(i) => Ok(i.to_string()),
                                toml::Value::Float(f) => Ok(f.to_string()),
                                toml::Value::Boolean(b) => Ok(b.to_string()),
                                other => Err(serde::de::Error::custom(format!(
                                    "unsupported array value type in args: {:?}",
                                    other
                                ))),
                            })
                            .collect::<Result<Vec<_>, M::Error>>()?;
                        format!("[{}]", values.join(","))
                    }
                    other => {
                        return Err(serde::de::Error::custom(format!(
                            "unsupported value type in args: {:?}",
                            other
                        )))
                    }
                };
                result.insert(key, s);
            }
            Ok(result)
        }
    }

    deserializer.deserialize_map(ArgsVisitor)
}

fn deserialize_node_data<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct WasmDataVisitor;

    impl<'de> Visitor<'de> for WasmDataVisitor {
        type Value = Option<HashMap<String, String>>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("null or a map with string keys and string or primitive values")
        }

        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            deserialize_args(d).map(Some)
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut result = HashMap::new();
            while let Some(key) = map.next_key::<String>()? {
                let value = map.next_value::<toml::Value>()?;
                let s = match value {
                    toml::Value::String(s) => s,
                    toml::Value::Integer(i) => i.to_string(),
                    toml::Value::Float(f) => f.to_string(),
                    toml::Value::Boolean(b) => b.to_string(),
                    other => {
                        return Err(serde::de::Error::custom(format!(
                            "unsupported value type in node_data: {:?}",
                            other
                        )))
                    }
                };
                result.insert(key, s);
            }
            Ok(Some(result))
        }
    }

    deserializer.deserialize_option(WasmDataVisitor)
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    /// Node identifier; keyed TOML uses it as the node table key.
    pub id: String,
    #[serde(rename = "type")]
    pub node_type: String,
    #[serde(default)]
    pub routes: Vec<String>,
    #[serde(default)]
    pub queues: Option<Vec<u32>>,
    /// Custom packet metadata fields used by this Wasm node. Native node
    /// metadata is defined by node code and selected through args. Wasm nodes
    /// receive bindings as `wabrix.metadata.<key> = "<type>:<offset>"`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata: Vec<MetadataFieldConfig>,
    /// Runtime bindings derived from code-defined and Wasm-declared metadata.
    #[serde(skip)]
    #[ts(skip)]
    pub(crate) metadata_bindings: HashMap<String, BoundMetadataField>,
    #[serde(default, deserialize_with = "deserialize_args")]
    pub args: HashMap<String, String>,
    /// Hot-updatable args: parsed once at startup, then mirrored into the typed
    /// NodeDynamicState for the fast path. Values here take precedence over `args`.
    #[serde(default, deserialize_with = "deserialize_args")]
    pub hot_args: HashMap<String, String>,
    /// Startup configuration shared by native and Wasm nodes.
    #[serde(default, deserialize_with = "deserialize_node_data")]
    pub node_data: Option<HashMap<String, String>>,
    /// Runtime configuration delivered through opcode 3 when supported by the node.
    pub hot_node_data: Option<HashMap<String, String>>,
    // * Target operational state of the individual node
    // * Allows overriding the pipeline-level state
    pub desired_state: Option<PipelineLifecycle>,
}

/// A custom metadata field declared for a Wasm node.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, TS)]
#[serde(deny_unknown_fields)]
pub struct MetadataFieldConfig {
    /// Semantic name shared with the Wasm implementation.
    pub key: String,
    /// Primitive payload type supported by the metadata cache.
    #[serde(rename = "type")]
    pub field_type: MetadataFieldType,
    /// Whether this Wasm node reads, writes, or both reads and writes the field.
    pub access: MetadataAccess,
    /// Writers default to cached placement. `false` is rejected until spillover exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_preferred: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundMetadataField {
    pub(crate) field_type: MetadataFieldType,
    pub(crate) binding: MetadataFieldBinding,
}

fn metadata_uses_for_node(node: &NodeConfig) -> Result<Vec<MetadataUse>> {
    if !node.metadata.is_empty() && node.node_type != "WasmEngine" {
        return Err(anyhow!(
            "Pipeline node '{}': custom metadata declarations are supported only by WasmEngine nodes",
            node.id
        ));
    }

    let mut uses = Vec::with_capacity(node.metadata.len() + 1);
    if let Some(metadata_use) = metadata_use_for_node(
        &node.id,
        &node.node_type,
        node.args.get(RX_TIMESTAMP_ARG).map(String::as_str),
    )? {
        uses.push(metadata_use);
    }

    let mut node_keys = HashSet::new();
    for metadata in &node.metadata {
        if metadata.key.trim().is_empty() {
            return Err(anyhow!(
                "Node '{}': metadata key must not be empty",
                node.id
            ));
        }
        if !node_keys.insert(metadata.key.as_str())
            || uses
                .iter()
                .any(|field| field.key.as_str() == metadata.key.as_str())
        {
            return Err(anyhow!(
                "Node '{}': metadata key '{}' is declared more than once",
                node.id,
                metadata.key
            ));
        }

        if metadata.access == MetadataAccess::Read && metadata.cache_preferred.is_some() {
            return Err(anyhow!(
                "Node '{}': read-only metadata key '{}' cannot set cache_preferred",
                node.id,
                metadata.key
            ));
        }
        if metadata.access != MetadataAccess::Read && metadata.cache_preferred == Some(false) {
            return Err(anyhow!(
                "Node '{}': metadata key '{}' requests UMEM placement, but metadata spill-over is not supported",
                node.id,
                metadata.key
            ));
        }

        uses.push(MetadataUse {
            key: metadata.key.clone(),
            field_type: metadata.field_type,
            access: metadata.access,
        });
    }

    Ok(uses)
}

#[derive(Debug, Clone)]
pub struct NodeInstance {
    pub node_config: NodeConfig,
    pub state: NodeDynamicState,
    pub node_instance_id: NodeInstanceId,
}

impl NodeConfig {
    /// Returns the value for `key` from `hot_args` if present, otherwise from `args`.
    pub fn effective_arg(&self, key: &str) -> Option<&String> {
        self.hot_args.get(key).or_else(|| self.args.get(key))
    }

    /// Builds the configuration map passed to an engine during startup.
    ///
    /// Values in hot node data override `node_data`, while derived startup
    /// values such as `batch_size` and `batch_size_variance` take final precedence.
    pub fn startup_node_data(&self) -> HashMap<String, String> {
        let mut data = self.node_data.clone().unwrap_or_default();
        data.extend(self.wasm_hot_node_data());

        if let Some(batch_size) = self.args.get("batch_size") {
            data.insert("batch_size".to_string(), batch_size.clone());
        }
        if let Some(batch_size_variance) = self.args.get("batch_size_variance") {
            data.insert(
                "batch_size_variance".to_string(),
                batch_size_variance.clone(),
            );
        }

        self.add_metadata_bindings(&mut data);

        data
    }

    /// Returns plugin hot data, including the inspector's `sequence_check`
    /// setting when it is declared in `hot_args`.
    pub fn wasm_hot_node_data(&self) -> HashMap<String, String> {
        let mut data = self.hot_node_data.clone().unwrap_or_default();
        if self.node_type == "WasmEngine" {
            if let Some(sequence_check) = self.hot_args.get("sequence_check") {
                data.insert("sequence_check".to_string(), sequence_check.clone());
            }
        }
        data
    }

    pub(crate) fn add_metadata_bindings(&self, data: &mut HashMap<String, String>) {
        for (key, field) in &self.metadata_bindings {
            data.insert(
                format!("wabrix.metadata.{key}"),
                format!(
                    "{}:{}",
                    field.field_type.as_str(),
                    field.binding.byte_offset()
                ),
            );
        }
    }

    pub(crate) fn metadata_binding(&self, key: &str) -> Option<MetadataU64Binding> {
        match self.metadata_bindings.get(key)?.binding {
            MetadataFieldBinding::U64(binding) => Some(binding),
            _ => None,
        }
    }

    /// Resolve an argument which may be specified once per pipeline worker.
    /// Scalar arguments retain their existing meaning; array arguments select
    /// the value at the worker's position in the pipeline worker list.
    pub fn worker_arg(&self, key: &str, worker_index: usize) -> Option<String> {
        let value = self.effective_arg(key)?;
        let trimmed = value.trim();
        if !(trimmed.starts_with('[') && trimmed.ends_with(']')) {
            return Some(value.clone());
        }

        let inner = &trimmed[1..trimmed.len() - 1];
        inner
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .nth(worker_index)
            .map(str::to_owned)
    }
}

/// Represents a specific instance of a pipeline assigned to a worker.
/// A worker might run multiple of these (e.g., "wire f0->f1" and "wire f1->f0").
#[derive(Debug, Clone)]
pub struct PipelineInstance {
    pub name: String,
    /// Position of this worker in the pipeline's configured worker list.
    pub worker_index: usize,
    pub node_instances: Vec<NodeInstance>,
    pub poll_frequency: u64,
    pub desired_state: Option<PipelineLifecycle>,
}

/// Configuration for a single Worker Thread.
#[derive(Clone)]
pub struct WorkerBuilderConfig {
    pub id: u32,      // The Worker ID (unique)
    pub core_id: u32, // The CPU Core to pin to
    pub turbo: bool,
    pub pipelines: Vec<PipelineInstance>, // List of pipelines this worker runs
}

impl WabricksConfig {
    /// Load configuration from a TOML file and validate it
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let contents = std::fs::read_to_string(path)?;
        Self::from_toml_str(&contents)
    }

    pub fn from_toml_str(toml_str: &str) -> Result<Self> {
        let mut toml_value: toml::Value = toml::from_str(toml_str)?;
        normalize_keyed_toml(&mut toml_value)?;
        let mut config: WabricksConfig = toml_value.try_into()?;
        for pipeline in &mut config.pipelines {
            for node in &mut pipeline.nodes {
                let context = format!("pipeline `{}`, node `{}`", pipeline.name, node.id);
                expand_file_path_args(&mut node.args, &format!("{context}.args"))?;
                expand_file_path_args(&mut node.hot_args, &format!("{context}.hot_args"))?;

                if node.node_type == "PacketGenerator" {
                    node.args.remove("cmd");
                }
            }
        }
        config.validate()?;
        config.assign_metadata_bindings()?;
        // Derive and store per-interface serving worker cores so they are available
        // to interface setup / IRQ affinity logic even when only the raw iface list
        // (rather than full pipeline analysis) is consulted downstream.
        config.populate_iface_serving_cores();
        Ok(config)
    }

    /// Serialize the in-memory configuration using the keyed TOML schema.
    pub fn to_toml_string(&self) -> Result<String> {
        let value = toml::Value::try_from(self)?;
        let value = keyed_toml_value(value)?;
        Ok(toml::to_string_pretty(&value)?)
    }

    /// sets the name of the interface for single i/f applications like ipblower
    pub fn set_interface_0(&mut self, iface_name: &str) {
        self.wabrix.ifaces[0].name = iface_name.to_string();
        self.wabrix.xsk[0].iface = iface_name.to_string();
    }

    pub fn set_zerocopy(&mut self, b_zc: bool) {
        self.wabrix.xsk[0].zerocopy = b_zc;
    }

    pub fn set_worker_core(&mut self, core: usize) {
        self.wabrix.workers[0].core = core;
    }

    fn assign_metadata_bindings(&mut self) -> Result<()> {
        for pipeline in &mut self.pipelines {
            let mut fields = Vec::<MetadataUse>::new();
            let mut field_indexes = HashMap::<String, usize>::new();
            let mut node_metadata_keys = Vec::with_capacity(pipeline.nodes.len());

            for node in &mut pipeline.nodes {
                node.metadata_bindings.clear();
                let metadata_uses = metadata_uses_for_node(node)?;
                let mut node_keys = Vec::with_capacity(metadata_uses.len());
                for metadata_use in metadata_uses {
                    node_keys.push(metadata_use.key.clone());
                    if let Some(&field_index) = field_indexes.get(&metadata_use.key) {
                        if fields[field_index].field_type != metadata_use.field_type {
                            return Err(anyhow!(
                                "Pipeline '{}': metadata key '{}' has conflicting types",
                                pipeline.name,
                                metadata_use.key
                            ));
                        }
                    } else {
                        let field_index = fields.len();
                        field_indexes.insert(metadata_use.key.clone(), field_index);
                        fields.push(metadata_use.clone());
                    }
                }
                node_metadata_keys.push(node_keys);
            }

            // Assign payload space from the end so larger typed values occupy
            // the aligned suffix. Reverse the stable ascending order to place
            // u64, u32, u16, then u8 fields while retaining first-seen order
            // within each type.
            let mut placement_order: Vec<usize> = (0..fields.len()).collect();
            placement_order.sort_by_key(|&index| fields[index].field_type.byte_width());

            let payload_base = METADATA_CACHE_PAYLOAD_OFFSET_IN_PDU_CORE;
            let mut payload_cursor = METADATA_CACHE_PAYLOAD_SIZE;
            let mut bindings = HashMap::<String, BoundMetadataField>::with_capacity(fields.len());
            for field_index in placement_order.into_iter().rev() {
                let metadata_use = &fields[field_index];
                let field_bytes = metadata_use.field_type.byte_width();
                let Some(candidate_start) = payload_cursor.checked_sub(field_bytes) else {
                    return Err(anyhow!(
                        "Pipeline '{}': metadata field '{}' ({}) cannot fit in the {}-byte PduCore cache",
                        pipeline.name,
                        metadata_use.key,
                        metadata_use.field_type.as_str(),
                        METADATA_CACHE_PAYLOAD_SIZE
                    ));
                };
                let candidate_address = payload_base + candidate_start;
                let aligned_address = candidate_address - candidate_address % field_bytes;
                let Some(byte_offset) = aligned_address.checked_sub(payload_base) else {
                    return Err(anyhow!(
                        "Pipeline '{}': metadata field '{}' ({}) cannot be aligned within the {}-byte PduCore cache",
                        pipeline.name,
                        metadata_use.key,
                        metadata_use.field_type.as_str(),
                        METADATA_CACHE_PAYLOAD_SIZE
                    ));
                };
                let field_end = byte_offset + field_bytes;
                if field_end > payload_cursor || field_end > METADATA_CACHE_PAYLOAD_SIZE {
                    return Err(anyhow!(
                        "Pipeline '{}': metadata field '{}' ({}) cannot be aligned within the {}-byte PduCore cache",
                        pipeline.name,
                        metadata_use.key,
                        metadata_use.field_type.as_str(),
                        METADATA_CACHE_PAYLOAD_SIZE
                    ));
                }

                let byte_offset = u8::try_from(byte_offset).map_err(|_| {
                    anyhow!(
                        "Pipeline '{}': metadata field '{}' offset {} exceeds the binding format",
                        pipeline.name,
                        metadata_use.key,
                        byte_offset
                    )
                })?;
                let typed_binding = match metadata_use.field_type {
                    MetadataFieldType::U8 => MetadataFieldBinding::U8(MetadataU8Binding {
                        byte_offset: MetadataOffsetU8::try_from(byte_offset).map_err(|_| {
                            anyhow!(
                                "Pipeline '{}': metadata field '{}' (u8) has invalid byte offset {}",
                                pipeline.name,
                                metadata_use.key,
                                byte_offset
                            )
                        })?,
                    }),
                    MetadataFieldType::U16 => MetadataFieldBinding::U16(MetadataU16Binding {
                        byte_offset: MetadataOffsetU16::try_from(byte_offset).map_err(|_| {
                            anyhow!(
                                "Pipeline '{}': metadata field '{}' (u16) has invalid or unaligned byte offset {}",
                                pipeline.name,
                                metadata_use.key,
                                byte_offset
                            )
                        })?,
                    }),
                    MetadataFieldType::U32 => MetadataFieldBinding::U32(MetadataU32Binding {
                        byte_offset: MetadataOffsetU32::try_from(byte_offset).map_err(|_| {
                            anyhow!(
                                "Pipeline '{}': metadata field '{}' (u32) has invalid or unaligned byte offset {}",
                                pipeline.name,
                                metadata_use.key,
                                byte_offset
                            )
                        })?,
                    }),
                    MetadataFieldType::U64 => MetadataFieldBinding::U64(MetadataU64Binding {
                        byte_offset: MetadataOffsetU64::try_from(byte_offset).map_err(|_| {
                            anyhow!(
                                "Pipeline '{}': metadata field '{}' (u64) has invalid or unaligned byte offset {}",
                                pipeline.name,
                                metadata_use.key,
                                byte_offset
                            )
                        })?,
                    }),
                };

                bindings.insert(
                    metadata_use.key.clone(),
                    BoundMetadataField {
                        field_type: metadata_use.field_type,
                        binding: typed_binding,
                    },
                );
                payload_cursor = usize::from(byte_offset);
            }

            for (node, metadata_keys) in pipeline.nodes.iter_mut().zip(node_metadata_keys) {
                for key in metadata_keys {
                    let bound_field = *bindings.get(&key).expect("metadata field was collected");
                    node.metadata_bindings.insert(key, bound_field);
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_generator_pipeline(
        &mut self,
        num_workers: usize,
        base_core: usize,
        batch_sz: usize,
        pps: &str,
        no_packets: &str,
        dst_ip: Option<&str>,
        dst_mac: Option<&str>,
    ) {
        let total_pps = parse_suffixed_number(pps).unwrap_or(u64::MAX);
        let total_packets = parse_suffixed_number(no_packets).unwrap_or(0);

        // Calculate per-worker values for PPS. Keep at least 1 pps so a rounded
        // small value (e.g. "0.5") or fewer pps than workers never emits pps="0".
        let pps_per_worker = if total_pps == u64::MAX {
            u64::MAX
        } else {
            (total_pps / num_workers as u64).max(1)
        };

        // Calculate batch distribution
        let packets_per_worker_vec: Vec<u64> = if total_packets == 0 {
            vec![0; num_workers]
        } else {
            let total_batches = total_packets.div_ceil(batch_sz as u64);
            let base_batches_per_worker = total_batches / num_workers as u64;
            let extra_batches = total_batches % num_workers as u64;

            (0..num_workers)
                .map(|i| {
                    let batches = if i < extra_batches as usize {
                        base_batches_per_worker + 1
                    } else {
                        base_batches_per_worker
                    };
                    batches * batch_sz as u64
                })
                .collect()
        };

        // Safely structure UMEM configuration to use partitions
        self.wabrix.umem[0].partitions = num_workers as u32;
        self.wabrix.umem[0].frame_count = 65536 * num_workers as u32;
        self.wabrix.umem[0].head_room = 256;

        // Clear and build Workers dynamically
        self.wabrix.workers.clear();
        for worker_id in 0..num_workers {
            let worker = WorkerConfig {
                id: worker_id,
                core: base_core + worker_id,
                partitions: vec![PartitionRequest { umem: 0, count: 1 }],
                turbo: false,
            };
            self.wabrix.workers.push(worker);
        }

        // Clear and build XSK mappings for each queue
        self.wabrix.xsk.clear();
        for queue_id in 0..num_workers {
            let xsk_mapping = XskMapping {
                iface: self.wabrix.ifaces[0].name.clone(),
                queues: vec![queue_id as u32],
                umem: 0,
                rxq_size: 8192,
                txq_size: 8192,
                zerocopy: true,
                xdp_mode: default_xdp_mode(),
                poll_mode: default_poll_mode(),
                tx_service: TxService::default(),
                tx_inflight_limit: None,
                napi_poll_timeout_ns: default_napi_poll_timeout_ns(),
                busy_poll_ns: default_busy_poll_ns(),
                busy_poll_budget: default_busy_poll_budget(),
            };
            self.wabrix.xsk.push(xsk_mapping);
        }

        // Create a separate pipeline for each worker
        for (worker_id, &packets_for_this_worker) in packets_per_worker_vec.iter().enumerate() {
            // Naming standard: Even for a single worker, it becomes "generator_0"
            let pipeline = PipelineConfig {
                name: format!("generator_{}", worker_id),
                workers: vec![worker_id],
                nodes: vec![
                    // Node 1: PacketGenerator source
                    NodeConfig {
                        id: format!("wire.pctgen_{}", worker_id),
                        node_type: "PacketGenerator".to_string(),
                        routes: vec![format!("wire.tx_sink_{}", worker_id)],
                        queues: None,
                        metadata: Vec::new(),
                        metadata_bindings: HashMap::new(),
                        args: {
                            let mut args = HashMap::new();
                            args.insert("umem".to_string(), "0".to_string());
                            args.insert("batch_size".to_string(), batch_sz.to_string());
                            args.insert(
                                "no-packets".to_string(),
                                packets_for_this_worker.to_string(),
                            );
                            args.insert("pps".to_string(), pps_per_worker.to_string());
                            args.insert("autostart".to_string(), "true".to_string());
                            if let Some(ip) = dst_ip {
                                args.insert("dst_ip".to_string(), ip.to_string());
                            }
                            if let Some(mac) = dst_mac {
                                args.insert("dst_mac".to_string(), mac.to_string());
                            }
                            args
                        },
                        hot_args: HashMap::new(),
                        node_data: None,
                        hot_node_data: None,
                        desired_state: None,
                    },
                    // Node 2: BatchTxNode sink
                    NodeConfig {
                        id: format!("wire.tx_sink_{}", worker_id),
                        node_type: "BatchTxNode".to_string(),
                        routes: vec![],
                        queues: Some(vec![worker_id as u32]),
                        metadata: Vec::new(),
                        metadata_bindings: HashMap::new(),
                        args: {
                            let mut args = HashMap::new();
                            args.insert("sink_type".to_string(), "xsk".to_string());
                            args.insert(
                                "interface".to_string(),
                                self.wabrix.ifaces[0].name.clone(),
                            );
                            args
                        },
                        hot_args: HashMap::new(),
                        node_data: None,
                        hot_node_data: None,
                        desired_state: None,
                    },
                ],
                poll_frequency: default_poll_frequency(),
                lifecycle_state: None,
            };

            self.pipelines.push(pipeline);
        }
    }

    /// Validates that the defined UMEM resources are mathematically sufficient
    /// to support the requested XSK rings and hardware queues.
    pub fn validate_umem_resources(&self) -> Result<()> {
        for umem in &self.wabrix.umem {
            let mut hardware_locked_frames = 0;
            let mut socket_count = 0;

            // Find all XSK mappings that use this UMEM
            for xsk in &self.wabrix.xsk {
                if xsk.umem == umem.id {
                    let queues = xsk.queues.len() as u32;
                    socket_count += queues;

                    // The driver aggressively fills the RX ring from the Fill Queue (FQ).
                    // To be mathematically safe, we assume the hardware can lock up:
                    // FQ + RX ring + TX ring frames per socket.
                    hardware_locked_frames += queues * (umem.fq_size + xsk.rxq_size + xsk.txq_size);
                }
            }

            let total_required = hardware_locked_frames;

            // We need frames left over for the application pipelines to actually generate/buffer packets
            // We assume a minimum safe buffer of ~4096 frames per partition.
            let app_breathing_room = 4096 * umem.partitions;
            let safe_minimum = total_required + app_breathing_room;

            if umem.frame_count <= total_required {
                anyhow::bail!(
                    "🔥 UMEM {} Configuration Trap! Total frames ({}) cannot support the requested hardware rings.\n\
                    Hardware Locked (FQ+RX+TX across {} sockets): {}.\n\
                    Shortfall: {} frames.\n\
                    Fix: Increase `frame_count` or decrease ring sizes (fq_size, rxq_size) in your TOML!",
                    umem.id,
                    umem.frame_count,
                    socket_count,
                    hardware_locked_frames,
                    total_required - umem.frame_count
                );
            } else if umem.frame_count < safe_minimum {
                log::warn!(
                    "⚠️ UMEM {} is dangerously low on free frames.\n\
                    Total: {}, Hardware Locked: {}. Leaves only {} frames for {} workers to share.\n\
                    This may cause 'Starvation!' warnings under load. Consider increasing frame_count.",
                    umem.id,
                    umem.frame_count,
                    total_required,
                    umem.frame_count - total_required,
                    umem.partitions
                );
            } else {
                log::info!(
                    "✓ UMEM {} memory math verified (Total: {}, Hardware Locked: {}, Free for app: {})",
                    umem.id,
                    umem.frame_count,
                    total_required,
                    umem.frame_count - total_required
                );
            }
        }
        Ok(())
    }

    /// Validate the configuration for consistency and correctness
    fn validate(&self) -> Result<()> {
        if self.schema_version != CONFIG_SCHEMA_VERSION {
            return Err(anyhow!(
                "unsupported configuration schema version {}; expected {}",
                self.schema_version,
                CONFIG_SCHEMA_VERSION
            ));
        }

        let section = &self.wabrix;

        // 1. Validate that at least one of each component exists

        if section.umem.is_empty() {
            return Err(anyhow!("Configuration must define at least one UMEM"));
        }
        if section.xsk.is_empty() {
            return Err(anyhow!(
                "Configuration must define at least one XSK mapping"
            ));
        }

        // 2. Validate UMEM configurations
        let hugepage_size_bytes = default_hugepage_size_bytes()?;
        let mut umem_ids = HashSet::new();
        for umem_cfg in &section.umem {
            // UMEM group IDs index fixed-capacity runtime tables.
            if umem_cfg.id >= MAX_UMEM {
                return Err(anyhow!(
                    "UMEM id {} exceeds maximum supported group index {}",
                    umem_cfg.id,
                    MAX_UMEM - 1
                ));
            }

            // Check for duplicate UMEM IDs
            if !umem_ids.insert(umem_cfg.id) {
                return Err(anyhow!("Duplicate UMEM id: {}", umem_cfg.id));
            }

            // Validate UMEM parameters
            if umem_cfg.frame_size == 0 {
                return Err(anyhow!(
                    "UMEM {}: frame_size must be > 0 and power of 2",
                    umem_cfg.id
                ));
            }
            if umem_cfg.frame_count == 0 {
                return Err(anyhow!("UMEM {}: frame_count must be > 0", umem_cfg.id));
            }
            if umem_cfg.fq_size == 0 {
                return Err(anyhow!("UMEM {}: fq_size must be > 0", umem_cfg.id));
            }
            if umem_cfg.cq_size == 0 {
                return Err(anyhow!("UMEM {}: cq_size must be > 0", umem_cfg.id));
            }

            // Validate frame_size is a power of 2 (AF_XDP requirement)
            if !umem_cfg.frame_size.is_power_of_two() {
                return Err(anyhow!(
                    "UMEM {}: frame_size must be a power of 2, got {}",
                    umem_cfg.id,
                    umem_cfg.frame_size
                ));
            }

            // Validate head_room is reasonable
            if umem_cfg.head_room >= umem_cfg.frame_size {
                return Err(anyhow!(
                    "UMEM {}: head_room ({}) must be < frame_size ({})",
                    umem_cfg.id,
                    umem_cfg.head_room,
                    umem_cfg.frame_size
                ));
            }

            // Validate partition count is at least 1
            if umem_cfg.partitions == 0 {
                return Err(anyhow!(
                    "UMEM {}: partitions must be at least 1, got {}",
                    umem_cfg.id,
                    umem_cfg.partitions
                ));
            }

            // Validate that all frames are evenly divisible into partitions
            if umem_cfg.frame_count % umem_cfg.partitions != 0 {
                return Err(anyhow!(
                    "UMEM {}: frame_count ({}) must be evenly divisible by partitions ({})",
                    umem_cfg.id,
                    umem_cfg.frame_count,
                    umem_cfg.partitions
                ));
            }

            let umem_size_bytes = u64::from(umem_cfg.frame_count) * u64::from(umem_cfg.frame_size);
            if umem_size_bytes % hugepage_size_bytes != 0 {
                let frame_count_alignment = hugepage_size_bytes
                    / gcd_u64(hugepage_size_bytes, u64::from(umem_cfg.frame_size));
                let next_aligned_frame_count = u64::from(umem_cfg.frame_count)
                    .div_ceil(frame_count_alignment)
                    * frame_count_alignment;
                return Err(anyhow!(
                    "UMEM {}: frame_count ({}) × frame_size ({}) = {} bytes is not aligned to the system HugeTLB page size ({} bytes). With HugeTLB allocation, frame_count must be a multiple of {} for this frame_size; next aligned count is {}.",
                    umem_cfg.id,
                    umem_cfg.frame_count,
                    umem_cfg.frame_size,
                    umem_size_bytes,
                    hugepage_size_bytes,
                    frame_count_alignment,
                    next_aligned_frame_count
                ));
            }
        }

        // 3. Validate interface configurations
        let mut iface_names = HashSet::new();
        for iface_cfg in &section.ifaces {
            // Check for duplicate interface names
            if !iface_names.insert(iface_cfg.name.clone()) {
                return Err(anyhow!("Duplicate interface name: {}", iface_cfg.name));
            }

            // Check that interface exists on the system, unless it's a veth that will be created
            let is_veth = iface_cfg
                .r#type
                .as_ref()
                .map(|t| t == "veth")
                .unwrap_or(false);

            if !is_veth {
                check_interface_exists(&iface_cfg.name)?;
            } else {
                // Validate veth-specific fields
                if iface_cfg.peer.is_none() {
                    return Err(anyhow!(
                        "Veth interface '{}' requires 'peer' field",
                        iface_cfg.name
                    ));
                }
                if iface_cfg.namespace.is_none() && iface_cfg.master.is_none() {
                    return Err(anyhow!(
                        "Veth interface '{}' requires either 'namespace' or 'master' field",
                        iface_cfg.name
                    ));
                }
            }
        }

        // 4. Validate XSK mappings
        for (idx, xsk_cfg) in section.xsk.iter().enumerate() {
            if xsk_cfg.tx_service == TxService::Poll && xsk_cfg.poll_mode != "napi_busy_poll" {
                return Err(anyhow!(
                    "XSK mapping {}: tx_service='poll' requires poll_mode='napi_busy_poll'",
                    idx
                ));
            }
            if xsk_cfg.tx_inflight_limit.is_some() && xsk_cfg.poll_mode != "napi_busy_poll" {
                return Err(anyhow!(
                    "XSK mapping {}: tx_inflight_limit requires poll_mode='napi_busy_poll'",
                    idx
                ));
            }
            if xsk_cfg.napi_poll_timeout_ns >= NAPI_POLL_TIMEOUT_NS_LIMIT {
                return Err(anyhow!(
                    "XSK mapping {}: napi_poll_timeout_ns must be less than 1 second, got {} ns",
                    idx,
                    xsk_cfg.napi_poll_timeout_ns
                ));
            }

            // Validate referenced interface is defined in ifaces array
            if !iface_names.contains(&xsk_cfg.iface) {
                return Err(anyhow!(
                    "XSK mapping {}: references interface '{}' which is not defined in the ifaces array. Add it to ifaces like: {{ name = \"{}\" }}",
                    idx,
                    xsk_cfg.iface,
                    xsk_cfg.iface
                ));
            }

            // Validate referenced UMEM exists
            if !umem_ids.contains(&xsk_cfg.umem) {
                return Err(anyhow!(
                    "XSK mapping {}: references non-existent UMEM id {}",
                    idx,
                    xsk_cfg.umem
                ));
            }

            // Validate queues list is not empty
            if xsk_cfg.queues.is_empty() {
                return Err(anyhow!("XSK mapping {}: queues list cannot be empty", idx));
            }

            // Validate queue sizes
            if xsk_cfg.rxq_size == 0 {
                return Err(anyhow!("XSK mapping {}: rxq_size must be > 0", idx));
            }
            if xsk_cfg.txq_size == 0 {
                return Err(anyhow!("XSK mapping {}: txq_size must be > 0", idx));
            }

            // Validate queue sizes are powers of 2 (AF_XDP requirement)
            if !xsk_cfg.rxq_size.is_power_of_two() {
                return Err(anyhow!(
                    "XSK mapping {}: rxq_size must be a power of 2, got {}",
                    idx,
                    xsk_cfg.rxq_size
                ));
            }
            if !xsk_cfg.txq_size.is_power_of_two() {
                return Err(anyhow!(
                    "XSK mapping {}: txq_size must be a power of 2, got {}",
                    idx,
                    xsk_cfg.txq_size
                ));
            }
            if let Some(limit) = xsk_cfg.tx_inflight_limit {
                let max_limit = (xsk_cfg.txq_size / 2).max(1);
                if limit == 0 || limit > max_limit {
                    return Err(anyhow!(
                        "XSK mapping {}: tx_inflight_limit must be between 1 and half txq_size ({}), got {}",
                        idx,
                        max_limit,
                        limit
                    ));
                }
            }
        }

        // 5. Validate worker configurations
        if section.workers.is_empty() {
            return Err(anyhow!("Configuration must define at least one worker"));
        }

        let mut worker_ids = HashSet::new();
        let core_ids =
            core_affinity::get_core_ids().ok_or_else(|| anyhow!("Failed to get CPU core IDs"))?;
        let max_core_id = core_ids.len();

        for worker_cfg in &section.workers {
            // Check for duplicate worker IDs
            if !worker_ids.insert(worker_cfg.id) {
                return Err(anyhow!("Duplicate worker id: {}", worker_cfg.id));
            }

            // Validate core ID is within available cores
            if worker_cfg.core >= max_core_id {
                return Err(anyhow!(
                    "Worker {}: core {} exceeds available CPU cores ({})",
                    worker_cfg.id,
                    worker_cfg.core,
                    max_core_id
                ));
            }

            // Validate partition requests
            for partition_req in &worker_cfg.partitions {
                // Check that referenced UMEM exists
                if !umem_ids.contains(&partition_req.umem) {
                    return Err(anyhow!(
                        "Worker {}: partition request references non-existent UMEM id {}",
                        worker_cfg.id,
                        partition_req.umem
                    ));
                }

                // Check that count is > 0
                if partition_req.count == 0 {
                    return Err(anyhow!(
                        "Worker {}: partition request for UMEM {} has count = 0",
                        worker_cfg.id,
                        partition_req.umem
                    ));
                }

                // Find the UMEM config to check partition count
                let umem_cfg = section
                    .umem
                    .iter()
                    .find(|u| u.id == partition_req.umem)
                    .unwrap(); // Safe because we already checked umem_ids contains it

                // Check that requested count doesn't exceed available partitions
                if partition_req.count > umem_cfg.partitions as usize {
                    return Err(anyhow!(
                        "Worker {}: requests {} partitions from UMEM {} which only has {} partitions",
                        worker_cfg.id,
                        partition_req.count,
                        partition_req.umem,
                        umem_cfg.partitions
                    ));
                }
            }
        }

        // 5a. Validate total partition allocation doesn't exceed available partitions per UMEM
        let mut partition_allocation = vec![0usize; MAX_UMEM];

        for worker_cfg in &section.workers {
            for partition_req in &worker_cfg.partitions {
                partition_allocation[partition_req.umem] += partition_req.count;
            }
        }

        for umem_cfg in &section.umem {
            let total_requested = partition_allocation[umem_cfg.id];
            if total_requested > umem_cfg.partitions as usize {
                return Err(anyhow!(
                    "UMEM {}: total requested partitions ({}) exceeds available partitions ({})",
                    umem_cfg.id,
                    total_requested,
                    umem_cfg.partitions
                ));
            }
        }

        // 6. Validate pipeline configurations
        for pipeline in &self.pipelines {
            // Validate pipeline has at least one worker
            if pipeline.workers.is_empty() {
                return Err(anyhow!(
                    "Pipeline '{}': must have at least one worker",
                    pipeline.name
                ));
            }

            // Validate all referenced workers exist
            for &worker_id in &pipeline.workers {
                if !worker_ids.contains(&worker_id) {
                    return Err(anyhow!(
                        "Pipeline '{}': references non-existent worker {}",
                        pipeline.name,
                        worker_id
                    ));
                }
            }

            // Validate pipeline has at least one node
            if pipeline.nodes.is_empty() {
                return Err(anyhow!(
                    "Pipeline '{}': must have at least one node",
                    pipeline.name
                ));
            }

            // Native metadata comes from node code; Wasm nodes may declare
            // custom typed fields in TOML. Both feed the same pipeline layout.
            let mut metadata_writers = HashSet::new();
            let mut metadata_types = HashMap::new();
            for node in &pipeline.nodes {
                for metadata_use in metadata_uses_for_node(node)? {
                    if let Some(previous_type) = metadata_types.get(&metadata_use.key) {
                        if *previous_type != metadata_use.field_type {
                            return Err(anyhow!(
                                "Pipeline '{}': metadata key '{}' has conflicting types in node '{}'",
                                pipeline.name,
                                metadata_use.key,
                                node.id
                            ));
                        }
                    } else {
                        metadata_types.insert(metadata_use.key.clone(), metadata_use.field_type);
                    }

                    match metadata_use.access {
                        MetadataAccess::Read => {
                            if !metadata_writers.contains(&metadata_use.key) {
                                return Err(anyhow!(
                                    "Pipeline '{}': metadata key '{}' is read by node '{}' before any earlier node writes it",
                                    pipeline.name,
                                    metadata_use.key,
                                    node.id
                                ));
                            }
                        }
                        MetadataAccess::Write => {
                            metadata_writers.insert(metadata_use.key);
                        }
                        MetadataAccess::ReadWrite => {
                            if !metadata_writers.contains(&metadata_use.key) {
                                return Err(anyhow!(
                                    "Pipeline '{}': metadata key '{}' is read by node '{}' before any earlier node writes it",
                                    pipeline.name,
                                    metadata_use.key,
                                    node.id
                                ));
                            }
                            metadata_writers.insert(metadata_use.key);
                        }
                    }
                }
            }

            // Collect node IDs and validate uniqueness within pipeline
            let mut node_ids = HashSet::new();
            for node in &pipeline.nodes {
                if !node_ids.insert(node.id.clone()) {
                    return Err(anyhow!(
                        "Pipeline '{}': duplicate node id '{}'",
                        pipeline.name,
                        node.id
                    ));
                }
            }

            // Validate node references (routes, default)
            for node in &pipeline.nodes {
                for route_id in &node.routes {
                    if !node_ids.contains(route_id) {
                        return Err(anyhow!(
                            "Pipeline '{}': node '{}' routes to non-existent node '{}'",
                            pipeline.name,
                            node.id,
                            route_id
                        ));
                    }
                }

                // WASM nodes may bind one UMEM per pipeline worker, for example
                // `umem = [1, 1, 2, 2]`. Validate that mapping up front.
                if node.node_type == "WasmEngine" {
                    if let Some(raw_umem) = node.args.get("umem") {
                        let values = raw_umem
                            .strip_prefix('[')
                            .and_then(|v| v.strip_suffix(']'))
                            .map(|v| {
                                v.split(',')
                                    .map(str::trim)
                                    .filter(|v| !v.is_empty())
                                    .collect::<Vec<_>>()
                            });
                        if let Some(values) = values {
                            if values.len() != pipeline.workers.len() {
                                return Err(anyhow!(
                                    "Pipeline '{}': node '{}' umem array length ({}) must match workers array length ({})",
                                    pipeline.name, node.id, values.len(), pipeline.workers.len()
                                ));
                            }
                            for value in values {
                                value.parse::<usize>().map_err(|_| {
                                    anyhow!(
                                        "Pipeline '{}': node '{}' has invalid umem value '{}'",
                                        pipeline.name,
                                        node.id,
                                        value
                                    )
                                })?;
                            }
                        } else {
                            raw_umem.parse::<usize>().map_err(|_| {
                                anyhow!(
                                    "Pipeline '{}': node '{}' has invalid umem value '{}'",
                                    pipeline.name,
                                    node.id,
                                    raw_umem
                                )
                            })?;
                        }
                    }
                }

                // Validate PacketGenerator specific requirements
                if node.node_type == "PacketGenerator" {
                    // Accept pps from args (e.g. args = { pps = "1M" })
                    match node.effective_arg("pps") {
                        None => {
                            return Err(anyhow!(
                                "Pipeline '{}': node '{}' (PacketGenerator) requires 'pps' parameter",
                                pipeline.name,
                                node.id
                            ));
                        }
                        Some(pps_str) => match parse_suffixed_number(pps_str) {
                            Err(_) => {
                                return Err(anyhow!(
                                    "Pipeline '{}': node '{}' (PacketGenerator) invalid pps value '{}'",
                                    pipeline.name,
                                    node.id,
                                    pps_str
                                ));
                            }
                            Ok(0) => {
                                return Err(anyhow!(
                                    "Pipeline '{}': node '{}' (PacketGenerator) pps must be greater than 0",
                                    pipeline.name,
                                    node.id
                                ));
                            }
                            Ok(_) => {} // Valid
                        },
                    }
                }

                // Validate Rx/Tx nodes have queues array matching workers array length
                if node.node_type == "BatchRxNode" || node.node_type == "BatchTxNode" {
                    let queues = node.queues.as_ref().ok_or_else(|| {
                        anyhow!(
                            "Pipeline '{}': node '{}' ({}) requires a 'queues' array",
                            pipeline.name,
                            node.id,
                            node.node_type
                        )
                    })?;
                    if queues.is_empty() {
                        return Err(anyhow!(
                            "Pipeline '{}': node '{}' ({}) queues array cannot be empty",
                            pipeline.name,
                            node.id,
                            node.node_type
                        ));
                    }
                    if queues.len() != pipeline.workers.len() {
                        return Err(anyhow!(
                            "Pipeline '{}': node '{}' queues array length ({}) must match workers array length ({})",
                            pipeline.name,
                            node.id,
                            queues.len(),
                            pipeline.workers.len()
                        ));
                    }

                    // Validate referenced interface is defined in ifaces array
                    if let Some(iface) = node.args.get("interface") {
                        if !iface_names.contains(iface) {
                            return Err(anyhow!(
                                "Pipeline '{}': node '{}' references interface '{}' which is not defined in the ifaces array. Add it to ifaces like: {{ name = \"{}\" }}",
                                pipeline.name,
                                node.id,
                                iface,
                                iface
                            ));
                        }

                        // Validate that each queue referenced has a corresponding XSK socket
                        if let Some(queues) = &node.queues {
                            for &queue_id in queues {
                                let has_xsk_socket = section.xsk.iter().any(|xsk| {
                                    xsk.iface == *iface && xsk.queues.contains(&queue_id)
                                });

                                if !has_xsk_socket {
                                    return Err(anyhow!(
                                        "Pipeline '{}': node '{}' references queue {} on interface '{}', but no XSK socket is configured for this queue.\n\
                                         Add the queue to xsk config like: {{ iface = \"{}\", queues = [{}], umem = 0, ... }}",
                                        pipeline.name,
                                        node.id,
                                        queue_id,
                                        iface,
                                        iface,
                                        queue_id
                                    ));
                                }
                            }
                        }
                    }
                }
            }

            // Validate WasmEngine upstream UMEM consistency via graph propagation.
            {
                // Step A: Build interface -> umem mapping
                let mut iface_umems: HashMap<&str, Vec<usize>> = HashMap::new();
                for xsk in &section.xsk {
                    iface_umems
                        .entry(xsk.iface.as_str())
                        .or_default()
                        .push(xsk.umem);
                }

                // Step B: Build adjacency list (node -> targets)
                let mut targets_of: HashMap<&str, Vec<&str>> = HashMap::new();
                for node in &pipeline.nodes {
                    let targets = targets_of.entry(node.id.as_str()).or_default();
                    for route_id in &node.routes {
                        targets.push(route_id.as_str());
                    }
                }

                // Step C: Worklist for UMEM propagation
                let mut output_umems: HashMap<&str, HashSet<usize>> = HashMap::new();
                let mut worklist: Vec<&str> = Vec::new();

                // Initialize graph sources (Rx Nodes and Generators)
                for node in &pipeline.nodes {
                    let mut initial_umems = HashSet::new();

                    if node.node_type == "BatchRxNode" {
                        if let Some(iface) = node.args.get("interface") {
                            if let Some(umems) = iface_umems.get(iface.as_str()) {
                                for &u in umems {
                                    initial_umems.insert(u);
                                }
                            }
                        }
                    } else if node.node_type == "PacketGenerator" {
                        if let Some(u_str) = node.args.get("umem") {
                            if let Ok(u) = u_str.parse::<usize>() {
                                initial_umems.insert(u);
                            }
                        }
                    }

                    if !initial_umems.is_empty() {
                        output_umems.insert(node.id.as_str(), initial_umems);
                        worklist.push(node.id.as_str());
                    }
                }

                // Step D: Propagate UMEMs through the pipeline DAG
                while let Some(current_id) = worklist.pop() {
                    let current_outputs = output_umems.get(current_id).cloned().unwrap_or_default();
                    if let Some(targets) = targets_of.get(current_id) {
                        for &target_id in targets {
                            let target_outputs = output_umems.entry(target_id).or_default();
                            let mut changed = false;

                            for &u in &current_outputs {
                                if target_outputs.insert(u) {
                                    changed = true;
                                }
                            }
                            // If this node received a new UMEM, we must propagate its outputs
                            if changed {
                                worklist.push(target_id);
                            }
                        }
                    }
                }

                // Step E: Validate WASM engines against propagated data. A node
                // may specify one UMEM per worker, so compare the complete set
                // of configured values with the values that can reach it.
                for node in &pipeline.nodes {
                    if node.node_type == "WasmEngine" {
                        let wasm_umem_str = node.args.get("umem").ok_or_else(|| {
                            anyhow!(
                                "Pipeline '{}': {} '{}' is missing 'umem' argument",
                                pipeline.name,
                                node.node_type,
                                node.id
                            )
                        })?;

                        let configured_umems = wasm_umem_str
                            .strip_prefix('[')
                            .and_then(|v| v.strip_suffix(']'))
                            .map(|v| {
                                v.split(',')
                                    .map(str::trim)
                                    .filter(|entry| !entry.is_empty())
                                    .map(|entry| entry.parse::<usize>())
                                    .collect::<Result<Vec<_>, _>>()
                            })
                            .transpose()
                            .map_err(|_| {
                                anyhow!(
                                    "Pipeline '{}': Invalid 'umem' format for {} '{}'",
                                    pipeline.name,
                                    node.node_type,
                                    node.id
                                )
                            })?
                            .unwrap_or_else(|| {
                                wasm_umem_str
                                    .parse::<usize>()
                                    .map(|umem| vec![umem])
                                    .unwrap_or_default()
                            });

                        if configured_umems.is_empty() {
                            return Err(anyhow!(
                                "Pipeline '{}': Invalid 'umem' format for {} '{}'",
                                pipeline.name,
                                node.node_type,
                                node.id
                            ));
                        }

                        // Check that every possible incoming UMEM has a
                        // corresponding binding. This permits different
                        // workers of one node to use different UMEMs.
                        if let Some(reached_umems) = output_umems.get(node.id.as_str()) {
                            for &u in reached_umems {
                                if !configured_umems.contains(&u) {
                                    let bound = configured_umems[0];
                                    return Err(anyhow!(
                                        "Pipeline '{}': {} '{}' is bound to umem {}, but can receive PDUs from umem {} via upstream nodes.",
                                        pipeline.name, node.node_type, node.id, bound, u
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        // 7. Validate no duplicate ring assignments across pipelines
        // RX and TX halves of one AF_XDP socket may belong to different workers,
        // but each direction may have only one owner.
        use std::collections::HashMap;
        #[allow(clippy::type_complexity)]
        let mut queue_assignments: HashMap<
            (String, u32, &'static str),
            Vec<(String, String, usize)>,
        > = HashMap::new();

        for pipeline in &self.pipelines {
            for node in &pipeline.nodes {
                // Only check Rx and Tx nodes as they actually bind to hardware queues
                if node.node_type == "BatchRxNode" || node.node_type == "BatchTxNode" {
                    if let Some(interface) = node.args.get("interface") {
                        // Each queue in the node's queues array is assigned to a corresponding worker
                        if let Some(queues) = &node.queues {
                            for (idx, &queue_id) in queues.iter().enumerate() {
                                if idx < pipeline.workers.len() {
                                    let worker_id = pipeline.workers[idx];
                                    let direction = if node.node_type == "BatchRxNode" {
                                        "rx"
                                    } else {
                                        "tx"
                                    };
                                    let key = (interface.clone(), queue_id, direction);

                                    queue_assignments.entry(key).or_default().push((
                                        pipeline.name.clone(),
                                        node.id.clone(),
                                        worker_id,
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }

        // Check for conflicts: same ring assigned to multiple workers.
        for ((interface, queue_id, direction), assignments) in &queue_assignments {
            if assignments.len() > 1 {
                // Check if all assignments are to the same worker (allowed - same pipeline instance)
                let first_worker = assignments[0].2;
                let all_same_worker = assignments.iter().all(|a| a.2 == first_worker);

                if !all_same_worker {
                    // Different workers trying to use the same queue - conflict!
                    let conflict_details: Vec<String> = assignments
                        .iter()
                        .map(|(pipeline, node, worker)| {
                            format!("pipeline '{}' node '{}' worker {}", pipeline, node, worker)
                        })
                        .collect();

                    return Err(anyhow!(
                        "Queue conflict: interface '{}' queue {} {} ring is assigned to multiple workers:\n  {}",
                        interface,
                        queue_id,
                        direction,
                        conflict_details.join("\n  ")
                    ));
                }
            }
        }

        // 8. Validate UMEM consistency: workers must have partitions from the same UMEM as their assigned queues
        // Build map: (interface, queue) -> umem_id from XSK config
        let mut queue_umem_map: HashMap<(String, u32), usize> = HashMap::new();
        for xsk in &section.xsk {
            for &queue_id in &xsk.queues {
                queue_umem_map.insert((xsk.iface.clone(), queue_id), xsk.umem);
            }
        }

        // Check each pipeline's queue assignments against worker UMEM allocations
        for pipeline in &self.pipelines {
            for node in &pipeline.nodes {
                if node.node_type == "BatchRxNode" || node.node_type == "BatchTxNode" {
                    if let Some(interface) = node.args.get("interface") {
                        // Each queue maps to a worker (queues[i] -> workers[i])
                        if let Some(queues) = &node.queues {
                            for (idx, &queue_id) in queues.iter().enumerate() {
                                if idx < pipeline.workers.len() {
                                    let worker_id = pipeline.workers[idx];

                                    // Get the UMEM assigned to this queue via XSK config
                                    if let Some(&xsk_umem_id) =
                                        queue_umem_map.get(&(interface.clone(), queue_id))
                                    {
                                        // Get the worker config to check its UMEM partition allocations
                                        if let Some(worker_cfg) =
                                            section.workers.iter().find(|w| w.id == worker_id)
                                        {
                                            // Check if worker has a partition from the same UMEM as the queue
                                            let has_matching_umem = worker_cfg
                                                .partitions
                                                .iter()
                                                .any(|p| p.umem == xsk_umem_id);

                                            if !has_matching_umem {
                                                let worker_umems: Vec<usize> = worker_cfg
                                                    .partitions
                                                    .iter()
                                                    .map(|p| p.umem)
                                                    .collect();

                                                return Err(anyhow!(
                                                    "UMEM mismatch: Pipeline '{}', node '{}' assigns queue {} (interface '{}') to worker {}.\n\
                                                     Queue {} is bound to UMEM {} (via xsk config), but worker {} only has partitions from UMEM(s): {:?}.\n\
                                                     Worker must have a partition from UMEM {} to use this queue.\n\
                                                     Fix: Either change worker {} to request a partition from UMEM {} or change the xsk config to use a different UMEM.",
                                                    pipeline.name,
                                                    node.id,
                                                    queue_id,
                                                    interface,
                                                    worker_id,
                                                    queue_id,
                                                    xsk_umem_id,
                                                    worker_id,
                                                    worker_umems,
                                                    xsk_umem_id,
                                                    worker_id,
                                                    xsk_umem_id
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        self.validate_umem_resources()?;

        Ok(())
    }

    /// Map of interface name -> configured XSK poll mode (defaulting to
    /// `userspace_ring_spin` when an interface has no XSK mapping).
    fn iface_poll_modes(&self) -> HashMap<String, String> {
        let mut modes: HashMap<String, String> = self
            .wabrix
            .ifaces
            .iter()
            .map(|i| (i.name.clone(), default_poll_mode()))
            .collect();
        for xsk in &self.wabrix.xsk {
            modes.insert(xsk.iface.clone(), xsk.poll_mode.clone());
        }
        modes
    }

    /// Computes, per interface, the set of CPU cores whose workers serve that
    /// interface's RX queues (the "serving worker cores").
    ///
    /// IRQ/NAPI affinity follows the RX ring owner. A TX-only worker may
    /// legitimately run on another core when RX and TX halves of an AF_XDP socket
    /// are split, so only `BatchRxNode` pipelines contribute to this map.
    fn compute_iface_serving_cores(&self) -> HashMap<String, Vec<usize>> {
        let mut iface_serving_cores: HashMap<String, Vec<usize>> = HashMap::new();
        for pipeline in &self.pipelines {
            for node in &pipeline.nodes {
                if node.node_type != "BatchRxNode" {
                    continue;
                }
                let Some(iface) = node.args.get("interface") else { continue };
                if let Some(queues) = &node.queues {
                    for (idx, _) in queues.iter().enumerate() {
                        if idx < pipeline.workers.len() {
                            let worker_id = pipeline.workers[idx];
                            push_worker_core(
                                self,
                                &mut iface_serving_cores,
                                iface.clone(),
                                worker_id,
                            );
                        }
                    }
                } else {
                    for &worker_id in &pipeline.workers {
                        push_worker_core(self, &mut iface_serving_cores, iface.clone(), worker_id);
                    }
                }
            }
        }
        iface_serving_cores
    }

    /// Populate each `InterfaceConfig.serving_worker_cores` in-place so that the
    /// derived serving cores are visible to downstream consumers (interface setup,
    /// IRQ affinity) without requiring a separate clone.
    pub fn populate_iface_serving_cores(&mut self) {
        let iface_serving_cores = self.compute_iface_serving_cores();
        for iface in &mut self.wabrix.ifaces {
            if let Some(cores) = iface_serving_cores.get(&iface.name) {
                iface.serving_worker_cores.clone_from(cores);
            }
        }
    }

    /// Builds interface check configurations describing poll modes, configured IRQ cores,
    /// and serving worker cores for pre-flight system checks.
    pub fn interface_check_configs(&self) -> Vec<wabrix_base::system::InterfaceCheckConfig> {
        let iface_poll_modes = self.iface_poll_modes();
        let iface_serving_cores = self.compute_iface_serving_cores();

        self.wabrix
            .ifaces
            .iter()
            .map(|iface| {
                let poll_mode = iface_poll_modes
                    .get(&iface.name)
                    .cloned()
                    .unwrap_or_else(|| "userspace_ring_spin".to_string());
                let serving_worker_cores = iface_serving_cores
                    .get(&iface.name)
                    .cloned()
                    .unwrap_or_default();
                wabrix_base::system::InterfaceCheckConfig {
                    name: iface.name.clone(),
                    poll_mode,
                    irq_core: iface.irq_core,
                    serving_worker_cores,
                }
            })
            .collect()
    }

    pub fn to_system_builder(&self) -> anyhow::Result<SystemBuilder> {
        // --- STEP 1: Build Lookups (Who owns which queue?) ---

        // Map: Worker ID -> Core ID (indexed by worker_id, dense 0..N)
        let max_worker_id = self.wabrix.workers.iter().map(|w| w.id).max().unwrap_or(0);
        let mut worker_core_map: Vec<Option<usize>> = vec![None; max_worker_id + 1];
        for w in &self.wabrix.workers {
            worker_core_map[w.id] = Some(w.core);
        }

        // Map each ring direction independently. RX and TX halves of one AF_XDP
        // socket may intentionally belong to different workers.
        let mut queue_owner_map: HashMap<(String, u32, &'static str), usize> = HashMap::new();

        for pipeline in &self.pipelines {
            for node in &pipeline.nodes {
                // If a node has explicit queues assigned (e.g. Rx/Tx nodes)
                if let Some(queues) = &node.queues {
                    // Validation: Ensure queues match workers 1:1
                    if queues.len() != pipeline.workers.len() {
                        return Err(anyhow!(
                            "Pipeline '{}': Node '{}' has {} queues but {} workers. Must be equal.",
                            pipeline.name,
                            node.id,
                            queues.len(),
                            pipeline.workers.len()
                        ));
                    }

                    // Try to identify the interface. Usually passed in 'args'.
                    // If 'interface' is missing, we skip mapping (assuming it's not a hardware-bound node).
                    let direction = match node.node_type.as_str() {
                        "BatchRxNode" => Some("rx"),
                        "BatchTxNode" => Some("tx"),
                        _ => None,
                    };

                    if let (Some(iface), Some(direction)) = (node.args.get("interface"), direction)
                    {
                        for (i, &queue_id) in queues.iter().enumerate() {
                            let worker_id = pipeline.workers[i];

                            // Detect conflicts: each ring direction has one owner.
                            if let Some(&existing_owner) =
                                queue_owner_map.get(&(iface.clone(), queue_id, direction))
                            {
                                if existing_owner != worker_id {
                                    return Err(anyhow!(
                                        "Configuration Conflict: Interface '{}' Queue {} {} ring is assigned to both Worker {} and Worker {}",
                                        iface,
                                        queue_id,
                                        direction,
                                        existing_owner,
                                        worker_id
                                    ));
                                }
                            }
                            queue_owner_map.insert((iface.clone(), queue_id, direction), worker_id);
                        }
                    }
                }
            }
        }

        // --- STEP 2: Create Runtime UMEM Configs ---

        let mut runtime_umems: Vec<Option<Arc<RuntimeUmemConfig>>> = vec![None; MAX_UMEM];
        // Absolute frame positions are sequential across UMEM groups by definition order.
        let mut current_absolute_frame_idx = 0;

        for umem_cfg in &self.wabrix.umem {
            let frame_size_log2 = umem_cfg.frame_size.trailing_zeros() as u8;
            let rc = Arc::new(RuntimeUmemConfig {
                group_id: umem_cfg.id,
                frame_size: umem_cfg.frame_size,
                frame_size_log2,
                frame_count: umem_cfg.frame_count,
                head_room: umem_cfg.head_room,
                fq_size: umem_cfg.fq_size,
                cq_size: umem_cfg.cq_size,
                group_start_frame_idx: current_absolute_frame_idx,
                partitions: umem_cfg.partitions,
            });

            runtime_umems[umem_cfg.id] = Some(rc);
            current_absolute_frame_idx += umem_cfg.frame_count;
        }

        // --- STEP 3: Create XdpSocketConfigs ---

        let mut xdp_socket_configs = Vec::new();

        for xsk_map in &self.wabrix.xsk {
            // Get the UMEM config for this mapping
            let umem_config = runtime_umems[xsk_map.umem].as_ref().ok_or_else(|| {
                anyhow!("XSK mapping references unknown UMEM ID {}", xsk_map.umem)
            })?;

            for &queue_id in &xsk_map.queues {
                // The socket is created using the RX owner when present. The
                // RX and TX halves are rebound to their actual workers when
                // the pipeline nodes take ownership of them.
                let worker_id = queue_owner_map
                    .get(&(xsk_map.iface.clone(), queue_id, "rx"))
                    .or_else(|| queue_owner_map.get(&(xsk_map.iface.clone(), queue_id, "tx")))
                    .copied()
                    .ok_or_else(|| anyhow!(
                        "XSK Config Error: Interface '{}' Queue {} is defined but neither its RX nor TX ring is assigned to a worker.",
                        xsk_map.iface, queue_id
                    ))?;

                let core_id = worker_core_map
                    .get(worker_id)
                    .and_then(|opt| *opt)
                    .ok_or_else(|| anyhow!("Worker ID {} not found in workers list", worker_id))?;

                let id_string =
                    format!("{} queue {} worker {}", xsk_map.iface, queue_id, worker_id);

                xdp_socket_configs.push(XdpSocketConfig {
                    id_string,
                    interface: xsk_map.iface.clone(),
                    queue_id,
                    core_id,
                    worker_id,
                    rx_queue_size: xsk_map.rxq_size,
                    tx_queue_size: xsk_map.txq_size,
                    zerocopy: xsk_map.zerocopy,
                    umem_config: umem_config.clone(),
                    xdp_mode: xsk_map.xdp_mode.clone(),
                    poll_mode: xsk_map.poll_mode.clone(),
                    tx_service: xsk_map.tx_service,
                    tx_inflight_limit: xsk_map.tx_inflight_limit,
                    napi_poll_timeout_ns: xsk_map.napi_poll_timeout_ns,
                    busy_poll_ns: xsk_map.busy_poll_ns,
                    busy_poll_budget: xsk_map.busy_poll_budget,
                    rx_timestamp: self
                        .wabrix
                        .ifaces
                        .iter()
                        .find(|iface| iface.name == xsk_map.iface)
                        .map(|iface| iface.rx_timestamp)
                        .unwrap_or(false),
                    napi_flush_timeout_ns: self
                        .wabrix
                        .ifaces
                        .iter()
                        .find(|iface| iface.name == xsk_map.iface)
                        .and_then(|iface| iface.napi.as_ref())
                        .map(|napi| napi.flush_timeout_ns)
                        .unwrap_or(0),
                });
            }
        }
        // --- STEP 4: Extract worker partition requests ---

        let mut worker_partitions: Vec<Option<Vec<PartitionRequest>>> =
            vec![None; max_worker_id + 1];
        for worker_cfg in &self.wabrix.workers {
            worker_partitions[worker_cfg.id] = Some(worker_cfg.partitions.clone());
        }

        // --- STEP 5: Build System Workers (Existing Logic) ---

        let mut system_builder = SystemBuilder {
            workers: Vec::new(),
            xdp_socket_configs,
            runtime_umems,
            #[cfg(feature = "wasm")]
            wasm_managers: vec![None; MAX_UMEM],
            worker_partitions,
        };

        // Iterate over every defined pipeline
        for pipeline_conf in &self.pipelines {
            // Validate that we have workers to process this pipeline
            if pipeline_conf.workers.is_empty() {
                return Err(anyhow!(
                    "Pipeline '{}' has no workers assigned",
                    pipeline_conf.name
                ));
            }

            // Iterate over the workers assigned to this pipeline
            // Note: We use 'enumerate' to get the index (i) to pick the right queue
            for (worker_idx_in_pipeline, &worker_id) in pipeline_conf.workers.iter().enumerate() {
                // 1. Resolve the Worker Configuration
                // CRITICAL: Find by ID, do not assume index matches ID, do not search by core.
                let worker_conf = self
                    .wabrix
                    .workers
                    .iter()
                    .find(|w| w.id == worker_id)
                    .ok_or_else(|| {
                        anyhow!(
                            "Pipeline '{}' references unknown worker {}",
                            pipeline_conf.name,
                            worker_id
                        )
                    })?;

                // 2. Find OR Create the SystemWorkerBuilder
                // CRITICAL: Check if we already created a builder for this worker_id
                // (e.g. from a previous pipeline loop).
                // We cannot use 'entry' API easily here because we are in a loop iterating over pipelines.
                let worker_builder_index = if let Some(idx) = system_builder
                    .workers
                    .iter()
                    .position(|w| w.id == worker_id as u32)
                {
                    idx
                } else {
                    system_builder.workers.push(WorkerBuilderConfig {
                        id: worker_id as u32,
                        core_id: worker_conf.core as u32, // Set affinity here
                        turbo: worker_conf.turbo,
                        pipelines: Vec::new(),
                    });
                    system_builder.workers.len() - 1
                };

                // 3. Construct the Pipeline Instance for this Worker
                // This is where we handle the specific "slice" of the pipeline this worker runs.
                let mut pipeline_instance_nodes = Vec::new();

                for (node_index, node_conf) in pipeline_conf.nodes.iter().enumerate() {
                    // 4. Handle "Queues" Argument
                    // If the config defines "queues = [0, 1]", and this is the 2nd worker (index 1),
                    // we must pick '1'.
                    // If the config defines "queues = [2, 3]" and workers = [2, 2] (drop_if_0),
                    // 1st iteration (Worker 2) gets '2'.
                    // 2nd iteration (Worker 2) gets '3'.
                    // The architecture dictates a 1:1 map: queues[i] -> workers[i]
                    let mut assigned_queue = Vec::new();
                    if let Some(queues) = &node_conf.queues {
                        // Safety check: Ensure the node has enough queues for the assigned workers.
                        // (This should be caught by validate(), but good to check here).
                        if worker_idx_in_pipeline >= queues.len() {
                            return Err(anyhow!(
                                "Configuration Error: Pipeline '{}', Node '{}' has fewer queues ({}) than workers ({})",
                                pipeline_conf.name,
                                node_conf.id,
                                queues.len(),
                                pipeline_conf.workers.len()
                            ));
                        }

                        // Get the specific queue ID for this worker
                        assigned_queue = Vec::from([queues[worker_idx_in_pipeline]]);
                    }

                    // Resolve per-worker WASM arguments just like queues.
                    let mut args = node_conf.args.clone();
                    if node_conf.node_type == "WasmEngine" && args.contains_key("umem") {
                        let umem = node_conf.worker_arg("umem", worker_idx_in_pipeline)
                            .ok_or_else(|| anyhow!(
                                "Pipeline '{}', node '{}': umem has no value for worker position {}",
                                pipeline_conf.name, node_conf.id, worker_idx_in_pipeline
                            ))?;
                        args.insert("umem".to_string(), umem);
                    }

                    // Create the node instance for the builder
                    pipeline_instance_nodes.push(NodeInstance {
                        node_config: NodeConfig {
                            id: node_conf.id.clone(),
                            node_type: node_conf.node_type.clone(),
                            routes: node_conf.routes.clone(),
                            queues: Some(assigned_queue),
                            metadata: node_conf.metadata.clone(),
                            metadata_bindings: node_conf.metadata_bindings.clone(),
                            args,
                            hot_args: node_conf.hot_args.clone(),
                            node_data: node_conf.node_data.clone(),
                            hot_node_data: node_conf.hot_node_data.clone(),
                            desired_state: node_conf.desired_state.clone(),
                        },
                        state: NodeDynamicState::default(),
                        node_instance_id: NodeInstanceId::new(
                            node_index as u32,
                            worker_idx_in_pipeline as u32,
                            worker_id as u32,
                            pipeline_conf.name.clone(),
                            node_conf.id.clone(),
                            node_conf.node_type.clone(),
                        ),
                    });
                }

                // Append this pipeline configuration to the worker's list
                system_builder.workers[worker_builder_index]
                    .pipelines
                    .push(PipelineInstance {
                        name: pipeline_conf.name.clone(),
                        worker_index: worker_idx_in_pipeline,
                        node_instances: pipeline_instance_nodes,
                        poll_frequency: pipeline_conf.poll_frequency,
                        desired_state: pipeline_conf.lifecycle_state.clone(),
                    });
            }
        }

        Ok(system_builder)
    }
}

#[cfg(test)]
mod tests {
    use super::{NodeConfig, PipelineLifecycle, WabricksConfig, WorkerConfig};

    #[test]
    fn tx_service_defaults_to_sendto_and_both_choices_round_trip() {
        let mapping = "iface = 'lo'\nqueues = [0]\numem = 0\nrxq_size = 1024\ntxq_size = 1024\nzerocopy = true\n";
        let parsed: super::XskMapping = toml::from_str(mapping).unwrap();
        assert_eq!(parsed.tx_service, super::TxService::Sendto);
        for (setting, expected) in [
            ("sendto", super::TxService::Sendto),
            ("poll", super::TxService::Poll),
        ] {
            let parsed: super::XskMapping =
                toml::from_str(&format!("{mapping}tx_service = '{setting}'\n")).unwrap();
            assert_eq!(parsed.tx_service, expected);
            let round_trip: super::XskMapping =
                toml::from_str(&toml::to_string(&parsed).unwrap()).unwrap();
            assert_eq!(round_trip, parsed);
        }
    }

    #[test]
    fn tx_service_rejects_unknown_methods() {
        let mapping = "iface = 'lo'\nqueues = [0]\numem = 0\nrxq_size = 1024\ntxq_size = 1024\nzerocopy = true\ntx_service = 'unknown'\n";
        let error = toml::from_str::<super::XskMapping>(mapping).unwrap_err();
        assert!(error.to_string().contains("unknown variant"));
    }

    fn parse_config_fixture(toml_str: &str) -> anyhow::Result<WabricksConfig> {
        let mut value: toml::Value = toml::from_str(toml_str)?;
        let root = value
            .as_table_mut()
            .ok_or_else(|| anyhow::anyhow!("fixture root must be a table"))?;
        if let Some(wabrix) = root.get_mut("wabrix").and_then(toml::Value::as_table_mut) {
            for (collection, identity, numeric_key) in [
                ("ifaces", "name", false),
                ("umem", "id", true),
                ("workers", "id", true),
            ] {
                if matches!(wabrix.get(collection), Some(toml::Value::Table(_))) {
                    super::keyed_records_to_array(wabrix, collection, identity, numeric_key)?;
                }
            }
            if let Some(workers) = wabrix
                .get_mut("workers")
                .and_then(toml::Value::as_array_mut)
            {
                for worker in workers {
                    let worker = worker
                        .as_table_mut()
                        .ok_or_else(|| anyhow::anyhow!("fixture worker must be a table"))?;
                    if matches!(worker.get("partitions"), Some(toml::Value::Table(_))) {
                        super::keyed_records_to_array(worker, "partitions", "umem", true)?;
                    }
                }
            }
        }
        if matches!(root.get("pipelines"), Some(toml::Value::Table(_))) {
            super::keyed_records_to_array(root, "pipelines", "name", false)?;
        }
        if let Some(pipelines) = root
            .get_mut("pipelines")
            .and_then(toml::Value::as_array_mut)
        {
            for pipeline in pipelines {
                let pipeline = pipeline
                    .as_table_mut()
                    .ok_or_else(|| anyhow::anyhow!("fixture pipeline must be a table"))?;
                if matches!(pipeline.get("nodes"), Some(toml::Value::Table(_))) {
                    super::keyed_records_to_array(pipeline, "nodes", "id", false)?;
                }
                if let Some(nodes) = pipeline
                    .get_mut("nodes")
                    .and_then(toml::Value::as_array_mut)
                {
                    for node in nodes {
                        let node = node
                            .as_table_mut()
                            .ok_or_else(|| anyhow::anyhow!("fixture node must be a table"))?;
                        if matches!(node.get("metadata"), Some(toml::Value::Table(_))) {
                            super::keyed_records_to_array(node, "metadata", "key", false)?;
                        }
                    }
                }
            }
        }
        Ok(value.try_into()?)
    }

    #[test]
    fn worker_turbo_defaults_to_false_and_round_trips() {
        for (setting, expected) in [
            ("", false),
            ("turbo = true", true),
            ("turbo = false", false),
        ] {
            let worker: WorkerConfig =
                toml::from_str(&format!("id = 0\ncore = 2\n{setting}\n")).unwrap();
            assert_eq!(worker.turbo, expected);
            let serialized = toml::to_string(&worker).unwrap();
            let round_trip: WorkerConfig = toml::from_str(&serialized).unwrap();
            assert_eq!(round_trip.turbo, expected);
            assert!(serialized.contains(&format!("turbo = {expected}")));
        }
        assert!(WabricksConfig::default()
            .wabrix
            .workers
            .iter()
            .all(|worker| !worker.turbo));
    }

    #[test]
    fn worker_turbo_rejects_invalid_values() {
        for setting in ["\"invalid\"", "1"] {
            assert!(toml::from_str::<WorkerConfig>(&format!(
                "id = 0\ncore = 2\nturbo = {setting}\n"
            ))
            .is_err());
        }
    }

    #[test]
    fn test_duplicate_umem_id() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 },
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Duplicate UMEM id"));
    }

    #[test]
    fn test_desired_state_is_typed_enum() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 8192, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [pipelines."main"]
            workers = [0]
            [pipelines."main".desired_state]
            mode = "paused"

            [pipelines."main".nodes."drop"]
            type = "DropNode"
            [pipelines."main".nodes."drop".desired_state]
            mode = "running"
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        assert_eq!(
            config.pipelines[0].lifecycle_state,
            Some(PipelineLifecycle::Paused)
        );
        assert_eq!(
            config.pipelines[0].nodes[0].desired_state,
            Some(PipelineLifecycle::Running { delay_ms: None })
        );
    }

    #[test]
    fn node_data_and_hot_node_data_are_parsed_as_engine_contract_fields() {
        let node: NodeConfig = toml::from_str(
            r#"
                id = "tcp_engine"
                type = "TcpNode"

                [node_data]
                src_ip = "10.0.0.1"
                generation_rate = "1000k"

                [hot_node_data]
                generation_rate = "2000k"
            "#,
        )
        .unwrap();

        assert_eq!(
            node.node_data.as_ref().and_then(|data| data.get("src_ip")),
            Some(&"10.0.0.1".to_string())
        );
        assert_eq!(
            node.node_data
                .as_ref()
                .and_then(|data| data.get("generation_rate")),
            Some(&"1000k".to_string())
        );
        assert_eq!(
            node.hot_node_data
                .as_ref()
                .and_then(|data| data.get("generation_rate")),
            Some(&"2000k".to_string())
        );
    }

    #[test]
    fn startup_node_data_applies_shared_precedence() {
        let node: NodeConfig = toml::from_str(
            r#"
                id = "tcp_engine"
                type = "TcpNode"
                args = { batch_size = "256" }

                [node_data]
                generation_rate = "1000k"
                syn_limit = "10M"
                batch_size = "64"

                [hot_node_data]
                generation_rate = "2000k"
                batch_size = "128"
            "#,
        )
        .unwrap();

        let startup = node.startup_node_data();
        assert_eq!(startup.get("generation_rate"), Some(&"2000k".to_string()));
        assert_eq!(startup.get("syn_limit"), Some(&"10M".to_string()));
        assert_eq!(startup.get("batch_size"), Some(&"256".to_string()));
    }

    #[test]
    fn test_delayed_running_desired_state() {
        #[allow(dead_code)]
        #[derive(serde::Deserialize)]
        struct StateConfig {
            #[allow(dead_code)]
            state: PipelineLifecycle,
        }

        let state = toml::from_str::<StateConfig>(
            r#"
                [state]
                mode = "running"
                delay_ms = 1000
            "#,
        )
        .unwrap()
        .state;

        assert_eq!(
            state,
            PipelineLifecycle::Running {
                delay_ms: Some(1000)
            }
        );
    }

    #[test]
    fn test_delayed_running_rejects_non_numeric_delay() {
        #[derive(serde::Deserialize)]
        struct StateConfig {
            #[allow(dead_code)]
            state: PipelineLifecycle,
        }

        let result = toml::from_str::<StateConfig>(
            r#"
                [state]
                mode = "running"
                delay_ms = "soon"
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_desired_state_is_rejected() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 8192, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            workers = [
                { id = 0, core = 0 }
            ]

            [pipelines."main"]
            workers = [0]
            [pipelines."main".desired_state]
            mode = "offline"
        "#;

        let result = parse_config_fixture(toml_str);
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_frame_size_not_power_of_two() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2000, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("power of 2"));
    }

    #[test]
    fn test_nonexistent_interface_reference() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "eth1"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        // The error message changed to be more helpful
        assert!(
            err_msg.contains("not defined in the ifaces array")
                || err_msg.contains("non-existent interface")
        );
    }

    #[test]
    fn test_nonexistent_umem_reference() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 1
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("non-existent UMEM"));
    }

    #[test]
    fn test_invalid_rxq_size_not_power_of_two() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1000
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("rxq_size must be a power of 2"));
    }

    #[test]
    fn test_head_room_exceeds_frame_size() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 2048 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("head_room"));
    }

    #[test]
    fn test_mixed_umem_config() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 4096, txd = 4096 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 8192, fq_size = 4096, cq_size = 4096, head_room = 128 },
                { id = 1, frame_size = 2048, frame_count = 8192, fq_size = 4096, cq_size = 4096, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 },
                { id = 1, core = 1 },
                { id = 2, core = 2 },
                { id = 3, core = 3 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0, 1]
                umem = 0
                rxq_size = 4096
                txq_size = 4096
                zerocopy = true

            [[wabrix.xsk]]

            iface = "lo"
                queues = [2, 3]
                umem = 1
                rxq_size = 4096
                txq_size = 4096
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        // Verify we have 2 UMEM domains
        assert_eq!(config.wabrix.umem.len(), 2);

        // Verify we have 2 XSK mappings
        assert_eq!(config.wabrix.xsk.len(), 2);
    }

    #[test]
    fn test_empty_queues_list() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = []
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        // XSK validation happens before worker validation, so empty queues error comes first
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("queues list cannot be empty"));
    }

    #[test]
    fn test_empty_workers_list() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = []

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("at least one worker"));
    }

    #[test]
    fn test_duplicate_queue_assignment_different_workers() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]

            workers = [
                { id = 0, core = 0 },
                { id = 1, core = 1 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0, 1]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [pipelines."pipeline_a"]
            workers = [0]
                [pipelines."pipeline_a".nodes."rx_a"]
                type = "BatchRxNode"
                routes = ["drop_a"]
                queues = [0]
                args = { interface = "lo" }
                [pipelines."pipeline_a".nodes."drop_a"]
                type = "DropNode"

            [pipelines."pipeline_b"]
            workers = [1]
                [pipelines."pipeline_b".nodes."rx_b"]
                type = "BatchRxNode"
                routes = ["drop_b"]
                queues = [0]
                args = { interface = "lo" }
                [pipelines."pipeline_b".nodes."drop_b"]
                type = "DropNode"
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("Queue conflict"));
        assert!(err_msg.contains("lo"));
        assert!(err_msg.contains("queue 0"));
    }

    #[test]
    fn test_same_queue_same_worker_allowed() {
        // This should be allowed: same queue used by same worker in different pipelines
        // (though unusual, it's technically valid if both pipelines are scheduled on same worker)
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 65536, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0, 1]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 1

            [pipelines."pipeline_a"]
            workers = [0]
                [pipelines."pipeline_a".nodes."rx_a"]
                type = "BatchRxNode"
                routes = ["drop_a"]
                queues = [0]
                args = { interface = "lo" }
                [pipelines."pipeline_a".nodes."drop_a"]
                type = "DropNode"

            [pipelines."pipeline_b"]
            workers = [0]
                [pipelines."pipeline_b".nodes."rx_b"]
                type = "BatchRxNode"
                routes = ["drop_b"]
                queues = [0]
                args = { interface = "lo" }
                [pipelines."pipeline_b".nodes."drop_b"]
                type = "DropNode"
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_ok());
    }

    #[test]
    fn test_example_pipeline_test_0_toml() {
        let config = WabricksConfig::from_file("../wabrix/examples/pipeline_test_0.toml");
        assert!(
            config.is_ok(),
            "pipeline_test_0.toml should be valid: {:?}",
            config.err()
        );

        let config = config.unwrap();

        // Verify we have 3 pipelines
        assert_eq!(config.pipelines.len(), 3, "Should have 3 pipelines");

        // Keyed pipeline tables do not promise declaration order.
        for expected_name in ["l2_reflector", "drop_if_0", "drop_if_1"] {
            assert!(config
                .pipelines
                .iter()
                .any(|pipeline| pipeline.name == expected_name));
        }

        // Verify the named pipeline has the expected structure.
        let l2_reflector = config
            .pipelines
            .iter()
            .find(|pipeline| pipeline.name == "l2_reflector")
            .unwrap();
        assert_eq!(
            l2_reflector.workers,
            vec![0, 1],
            "l2_reflector should have workers [0, 1]"
        );
        assert_eq!(
            l2_reflector.nodes.len(),
            5,
            "l2_reflector should have 5 nodes"
        );

        // Verify RX node has queues at node level (not in args)
        let rx_node = &l2_reflector.nodes[0];
        assert_eq!(rx_node.id, "l2_reflector.rx_root");
        assert_eq!(rx_node.node_type, "BatchRxNode");
        assert_eq!(
            rx_node.queues,
            Some(vec![0, 1]),
            "RX node should have queues [0, 1]"
        );
        assert_eq!(
            rx_node.args.get("interface"),
            Some(&"enp2s0f0np0".to_string())
        );

        // Verify TX node has queues at node level
        let tx_node = &l2_reflector.nodes[3];
        assert_eq!(tx_node.id, "l2_reflector.tx_sink");
        assert_eq!(tx_node.node_type, "BatchTxNode");
        assert_eq!(
            tx_node.queues,
            Some(vec![0, 1]),
            "TX node should have queues [0, 1]"
        );
        assert_eq!(
            tx_node.args.get("interface"),
            Some(&"enp2s0f0np0".to_string())
        );

        // Verify classifier node has no queues (processing node)
        let classifier_node = &l2_reflector.nodes[1];
        assert_eq!(classifier_node.id, "l2_reflector.classifier");
        assert_eq!(classifier_node.node_type, "ClassifierNode");
        assert!(
            classifier_node.queues.is_none(),
            "Classifier should have no queues"
        );

        // Verify drop_if_1 pipeline with 4 workers
        let drop_if_1 = config
            .pipelines
            .iter()
            .find(|pipeline| pipeline.name == "drop_if_1")
            .unwrap();
        assert_eq!(
            drop_if_1.workers,
            vec![2, 2, 2, 2],
            "drop_if_1 should have 4 instances on worker 2"
        );
        let rx_node = &drop_if_1.nodes[0];
        assert_eq!(
            rx_node.queues,
            Some(vec![0, 1, 2, 3]),
            "drop_if_1 RX should have 4 queues"
        );
    }

    #[test]
    fn test_example_simple_pipeline_toml() {
        let config = WabricksConfig::from_file("../wabrix/examples/simple_pipeline.toml");
        assert!(
            config.is_ok(),
            "simple_pipeline.toml should be valid: {:?}",
            config.err()
        );

        let config = config.unwrap();

        // Verify we have 2 pipelines (wire f0 to f1, wire f1 to f0)
        assert_eq!(config.pipelines.len(), 2, "Should have 2 pipelines");

        // Verify both pipelines have workers [0, 1]
        assert_eq!(config.pipelines[0].workers, vec![0, 1]);
        assert_eq!(config.pipelines[1].workers, vec![0, 1]);

        // Verify first pipeline nodes have queues at node level
        let pipeline1 = &config.pipelines[0];
        assert_eq!(pipeline1.nodes[0].queues, Some(vec![0, 1]));
        assert_eq!(pipeline1.nodes[2].queues, Some(vec![0, 1]));

        // Verify telemetry node configuration with HashMap args
        let telemetry_node = &pipeline1.nodes[1];
        assert_eq!(telemetry_node.node_type, "TelemetryNode");
        assert_eq!(
            telemetry_node.args.get("algo"),
            Some(&"ethertype".to_string())
        );
        assert_eq!(telemetry_node.args.get("buckets"), Some(&"4".to_string()));
    }

    #[test]
    fn test_partition_requests_valid() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 4 },
                { id = 1, frame_size = 4096, frame_count = 8192, fq_size = 2048, cq_size = 2048, head_room = 256, partitions = 2 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0, 1]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 2
[wabrix.workers."0".partitions."1"]
            count = 1

            [wabrix.workers."1"]
            core = 1
[wabrix.workers."1".partitions."0"]
            count = 2
[wabrix.workers."1".partitions."1"]
            count = 1
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        assert!(config.validate().is_ok());

        // Verify partition requests were parsed correctly
        assert_eq!(config.wabrix.workers[0].partitions.len(), 2);
        assert_eq!(config.wabrix.workers[0].partitions[0].umem, 0);
        assert_eq!(config.wabrix.workers[0].partitions[0].count, 2);
        assert_eq!(config.wabrix.workers[0].partitions[1].umem, 1);
        assert_eq!(config.wabrix.workers[0].partitions[1].count, 1);
    }

    #[test]
    fn test_partition_requests_exceed_available() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 4 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 5
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("requests 5 partitions"));
    }

    #[test]
    fn test_partition_requests_total_exceeds_available() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 4 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0, 1]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 3

            [wabrix.workers."1"]
            core = 1
[wabrix.workers."1".partitions."0"]
            count = 2
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("total requested partitions (5) exceeds available partitions (4)"));
    }

    #[test]
    fn test_partition_requests_nonexistent_umem() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 4 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."1"]
            count = 2
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("references non-existent UMEM"));
    }

    #[test]
    fn test_partition_requests_zero_count() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 4 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 0
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("has count = 0"));
    }

    #[test]
    fn test_example_mixed_umem_workers_toml() {
        let config = WabricksConfig::from_file("../wabrix/examples/mixed_umem_workers.toml");
        assert!(
            config.is_ok(),
            "mixed_umem_workers.toml should be valid: {:?}",
            config.err()
        );

        let config = config.unwrap();

        // Verify UMEM partitions were parsed
        assert_eq!(config.wabrix.umem[0].partitions, 4);
        assert_eq!(config.wabrix.umem[1].partitions, 4);

        // Verify worker partition requests were parsed
        assert_eq!(config.wabrix.workers[0].partitions.len(), 2);
        assert_eq!(config.wabrix.workers[0].partitions[0].umem, 0);
        assert_eq!(config.wabrix.workers[0].partitions[0].count, 1);
        assert_eq!(config.wabrix.workers[0].partitions[1].umem, 1);
        assert_eq!(config.wabrix.workers[0].partitions[1].count, 1);

        assert_eq!(config.wabrix.workers[1].partitions.len(), 2);
        assert_eq!(config.wabrix.workers[1].partitions[0].umem, 0);
        assert_eq!(config.wabrix.workers[1].partitions[0].count, 1);
        assert_eq!(config.wabrix.workers[1].partitions[1].umem, 1);
        assert_eq!(config.wabrix.workers[1].partitions[1].count, 2);
    }

    #[test]
    fn test_umem_partitions_not_power_of_two_valid() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 18432, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 3 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_umem_partitions_zero() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 0 }
            ]

            workers = [
                { id = 0, core = 0 }
            ]

            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let result = config.validate();
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("partitions must be at least 1"));
    }

    #[test]
    fn test_umem_partitions_power_of_two_valid() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 16384, fq_size = 4096, cq_size = 4096, head_room = 128, partitions = 8 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 4
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        assert!(config.validate().is_ok());
    }

    /// Helper that builds a minimal TOML config string containing a pipeline whose
    /// PacketGenerator feeds a WasmEngine. The `gen_umem` / `wasm_umem`
    /// parameters control the `umem` arg on each node so we can provoke mismatches.
    fn wasm_umem_pipeline_toml(gen_umem: usize, wasm_umem: usize) -> String {
        format!(
            r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                {{ name = "lo", rxd = 2048, txd = 2048 }}
            ]
            umem = [
                {{ id = 0, frame_size = 2048, frame_count = 65536, fq_size = 1024, cq_size = 1024, head_room = 128 }},
                {{ id = 1, frame_size = 2048, frame_count = 65536, fq_size = 1024, cq_size = 1024, head_room = 128 }}
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0

            [pipelines."test_pipeline"]
            workers = [0]
                [pipelines."test_pipeline".nodes."gen"]
                type = "PacketGenerator"
                routes = ["wasm"]
                args = {{ umem = "{gen_umem}", pps = 100 }}

                [pipelines."test_pipeline".nodes."wasm"]
                type = "WasmEngine"
                routes = ["drop1", "drop2"]
                args = {{ umem = "{wasm_umem}", wasm_file_path = "dummy.wasm" }}

                [pipelines."test_pipeline".nodes."drop1"]
                type = "DropNode"

                [pipelines."test_pipeline".nodes."drop2"]
                type = "DropNode"
        "#
        )
    }

    #[test]
    fn test_wasm_engine_upstream_umem_match_is_accepted() {
        let toml_str = wasm_umem_pipeline_toml(0, 0);
        let config = parse_config_fixture(&toml_str).unwrap();
        assert!(config.validate().is_ok(), "identical umem should be valid");
    }

    #[test]
    fn test_wasm_engine_upstream_batchrx_umem_match_is_accepted() {
        // XSK binds "lo" to umem 0; WasmEngine also uses umem 0 → valid.
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            ifaces = [
                { name = "lo", rxd = 2048, txd = 2048 }
            ]
            umem = [
                { id = 0, frame_size = 2048, frame_count = 4096, fq_size = 1024, cq_size = 1024, head_room = 128 }
            ]
            [[wabrix.xsk]]
            iface = "lo"
                queues = [0]
                umem = 0
                rxq_size = 1024
                txq_size = 1024
                zerocopy = true

            [wabrix.workers."0"]
            core = 0
[wabrix.workers."0".partitions."0"]
            count = 1

            [pipelines."test_pipeline"]
            workers = [0]
                [pipelines."test_pipeline".nodes."rx"]
                type = "BatchRxNode"
                routes = ["wasm"]
                queues = [0]
                args = { interface = "lo" }

                [pipelines."test_pipeline".nodes."wasm"]
                type = "WasmEngine"
                routes = ["drop1", "drop2"]
                args = { umem = "0", wasm_file_path = "dummy.wasm" }

                [pipelines."test_pipeline".nodes."drop1"]
                type = "DropNode"

                [pipelines."test_pipeline".nodes."drop2"]
                type = "DropNode"
        "#;
        let config = parse_config_fixture(toml_str).unwrap();
        assert!(
            config.validate().is_ok(),
            "matching umem via XSK lookup should be valid"
        );
    }

    #[test]
    fn test_wasm_engine_upstream_umem_mismatch() {
        // We create a pipeline where:
        // BatchRxNode (UMEM 0) -> FastParserNode -> WasmEngine (UMEM 1)
        // The validation must traverse FastParserNode and catch the 0 -> 1 mismatch.
        let toml_str = r#"
        schema_version = 1
        [wabrix]
        [wabrix.ifaces."lo"]

        [wabrix.umem."0"]
        frame_size = 2048
        frame_count = 65536
        fq_size = 512
        cq_size = 512
        head_room = 128
        partitions = 1

        [wabrix.umem."1"]
        frame_size = 2048
        frame_count = 65536
        fq_size = 512
        cq_size = 512
        head_room = 128
        partitions = 1

            [[wabrix.xsk]]

        iface = "lo"
        queues = [0]
        umem = 0
        rxq_size = 512
        txq_size = 512
        zerocopy = true

        [wabrix.workers."0"]
        core = 0
[wabrix.workers."0".partitions."0"]
        count = 1

[wabrix.workers."0".partitions."1"]
        count = 1

        [pipelines."test_pipe"]
        workers = [0]

        [pipelines."test_pipe".nodes."rx"]
        type = "BatchRxNode"
        routes = ["parser"]
        queues = [0]
        [pipelines."test_pipe".nodes."rx".args]
        interface = "lo"

        [pipelines."test_pipe".nodes."parser"]
        type = "FastParserNode"
        routes = ["wasm"]
        [pipelines."test_pipe".nodes."parser".args]

        [pipelines."test_pipe".nodes."wasm"]
        type = "WasmEngine"
        [pipelines."test_pipe".nodes."wasm".args]
        umem = "1"
        "#;

        let result = WabricksConfig::from_toml_str(toml_str);

        // Assert that the configuration failed validation
        assert!(
            result.is_err(),
            "Configuration should have failed due to UMEM mismatch"
        );

        let err_msg = result.unwrap_err().to_string();

        // Assert it threw the correct specific error
        assert!(
            err_msg
                .contains("WasmEngine 'wasm' is bound to umem 1, but can receive PDUs from umem 0"),
            "Error message did not match expected output. Got: {}",
            err_msg
        );
    }

    #[test]
    fn test_interface_check_configs_resolution() {
        let toml_str = r#"
            schema_version = 1
            [wabrix]
            [wabrix.ifaces."enp2s0f0np0"]
            rxd = 8096
            txd = 8096
            irq_core = 8

            [wabrix.ifaces."enp2s0f1np1"]
            rxd = 8096
            txd = 8096
            irq_core = 3
[wabrix.ifaces."enp2s0f1np1".napi]
            flush_timeout_ns = 60000
            defer_irqs = 1024
            [wabrix.umem."0"]
            frame_size = 2048
            frame_count = 4096
            fq_size = 1024
            cq_size = 1024
            head_room = 128

            [wabrix.umem."1"]
            frame_size = 2048
            frame_count = 4096
            fq_size = 1024
            cq_size = 1024
            head_room = 128

            [[wabrix.xsk]]

            iface = "enp2s0f0np0"
            queues = [0]
            umem = 0
            rxq_size = 1024
            txq_size = 1024
            zerocopy = true

            [[wabrix.xsk]]

            iface = "enp2s0f1np1"
            queues = [0]
            umem = 1
            rxq_size = 1024
            txq_size = 1024
            zerocopy = true
            poll_mode = "napi_busy_poll"
            napi_poll_timeout_ns = 2050
            busy_poll_ns = 3000
            busy_poll_budget = 1024
            [wabrix.workers."0"]
            core = 2
[wabrix.workers."0".partitions."0"]
            count = 1

            [wabrix.workers."1"]
            core = 3
[wabrix.workers."1".partitions."1"]
            count = 1

            [pipelines."gen_pipe"]
            workers = [0]
                [pipelines."gen_pipe".nodes."tx_sink"]
                type = "BatchTxNode"
                queues = [0]
                args = { interface = "enp2s0f0np0", sink_type = "xsk" }

            [pipelines."inspect_pipe"]
            workers = [1]
                [pipelines."inspect_pipe".nodes."rx_source"]
                type = "BatchRxNode"
                queues = [0]
                args = { interface = "enp2s0f1np1" }
        "#;

        let config = parse_config_fixture(toml_str).unwrap();
        let checks = config.interface_check_configs();
        assert_eq!(checks.len(), 2);
        assert_eq!(config.wabrix.xsk[0].napi_poll_timeout_ns, 20_000);
        assert_eq!(config.wabrix.xsk[1].napi_poll_timeout_ns, 2050);
        assert_eq!(config.wabrix.xsk[1].busy_poll_ns, 3000);

        let iface0 = checks.iter().find(|c| c.name == "enp2s0f0np0").unwrap();
        assert_eq!(iface0.poll_mode, "userspace_ring_spin");
        assert_eq!(iface0.irq_core, Some(8));
        assert!(iface0.serving_worker_cores.is_empty());

        let iface1 = checks.iter().find(|c| c.name == "enp2s0f1np1").unwrap();
        assert_eq!(iface1.poll_mode, "napi_busy_poll");
        assert_eq!(iface1.irq_core, Some(3));
        assert_eq!(iface1.serving_worker_cores, vec![3]);
    }
}
