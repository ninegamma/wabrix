extern crate alloc;
extern crate core;

pub mod common;
pub mod frame_registry;
pub mod interface;
pub mod mailbox;
pub mod node_instance_id;
pub mod system;
pub mod telemetry;

use crate::frame_registry::{FrameReturnItem, FrameToken, MAX_PARTITIONS, MAX_UMEM};
use crate::interface::batch::Batch;
use core::fmt::Display;
use crossbeam_queue::ArrayQueue;
use std::sync::Arc;

/// Configuration specific to the shared memory region (UMEM).
/// All sockets in the same group MUST use identical values here.
#[derive(Debug, Clone)]
pub struct RuntimeUmemConfig {
    pub group_id: usize,
    pub frame_size: u32,
    /// log2(frame_size) for storage in u8
    pub frame_size_log2: u8,
    /// total frames in this group
    pub frame_count: u32,
    pub head_room: u32,
    pub fq_size: u32,
    pub cq_size: u32,
    ///the offset of the absolute frame index for this group
    pub group_start_frame_idx: u32,
    /// Number of partitions this UMEM is divided into
    pub partitions: u32,
}

impl Drop for RuntimeUmemConfig {
    fn drop(&mut self) {
        // This will ONLY print when the strong_count hits ZERO
        println!(
            "!!! KERNEL NOTIFY: Umem Group {} is physically DEALLOCATING now !!!",
            self.group_id
        );
    }
}

#[derive(Debug, Clone, Copy)]
#[repr(align(64))]
pub struct UmemPartition {
    /// Stable index used by the UMEM-local frame-index lookup table.
    pub partition_id: usize,
    pub worker_id: usize,     // Worker thread that owns this partition
    pub umem_group_id: usize, // Memory domain (UMEM group)
    pub start_idx: u32,       // Absolute frame index (used by system_builder for layout math)
    // end_idx is non-inclusive: [start_idx, end_idx)
    pub end_idx: u32, // Absolute frame index
    /// UMEM-relative start: local_start = start_idx - group_start_frame_idx
    pub local_start: u32,
    /// UMEM-relative end (non-inclusive): local_end = end_idx - group_start_frame_idx
    pub local_end: u32,
}

/// Direct lookup from a logical UMEM slot to its owning registry partition.
#[derive(Debug, Clone, Default)]
pub struct UmemPartitionMap {
    partition_size: u32,
    partition_ids: Vec<Option<u8>>,
}

/// Immutable per-socket cache for resolving an UMEM-local frame to its owner.
/// Entries correspond to logical partition slots, keeping the cache small
/// even when a UMEM contains many frames.
#[derive(Debug, Clone, Default)]
pub struct FrameOwnerLookup {
    partition_size: u32,
    partition_size_shift: u32,
    partition_size_is_power_of_two: bool,
    partition_size_reciprocal: u64,
    slots: Vec<Option<FramePartitionOwner>>,
}

#[derive(Debug, Clone, Copy)]
struct FramePartitionOwner {
    local_start: u32,
    local_end: u32,
    worker_id: usize,
}

impl FrameOwnerLookup {
    /// Resolves a frame to its owning worker, returning `None` for gaps and
    /// indices outside the configured UMEM.
    #[inline]
    pub fn worker_for_local_frame_idx(&self, local_idx: u32) -> Option<usize> {
        if self.partition_size == 0 {
            return None;
        }

        let slot = if self.partition_size_is_power_of_two {
            (local_idx >> self.partition_size_shift) as usize
        } else {
            // The floored reciprocal underestimates the quotient by at most
            // one for a u32 dividend; correct it to preserve exact division.
            let quotient = ((u64::from(local_idx) * self.partition_size_reciprocal) >> 32) as u32;
            let remainder = local_idx - quotient * self.partition_size;
            (quotient + u32::from(remainder >= self.partition_size)) as usize
        };

        let partition = self.slots.get(slot)?.as_ref()?;
        (local_idx >= partition.local_start && local_idx < partition.local_end)
            .then_some(partition.worker_id)
    }
}

/// Token and owning worker resolved from a UMEM group and local frame index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLocalFrame {
    pub frame_token: FrameToken,
    pub worker_id: usize,
}

impl UmemPartition {
    /// Checks whether this partition owns the UMEM-local frame identified by the token.
    #[inline]
    pub fn owns_frame_token(&self, frame_token: FrameToken) -> bool {
        frame_token.umem_id() as usize == self.umem_group_id
            && (self.local_start..self.local_end).contains(&frame_token.frame_index())
    }
}

/// Per-worker lockless lifecycle queue. Single-token entries use the high UMEM-ID
/// bit to mark retains; batched entries contain TX-completion releases.
#[derive(Clone)]
#[repr(align(64))]
pub struct SystemBus {
    /// Ordered lifecycle queue per worker; TX completions can be coalesced into batch items.
    pub bus_senders: Vec<Arc<ArrayQueue<FrameReturnItem>>>,
    /// partition metadata for owner resolution indexed by partition_id.
    pub partition_directory: Vec<Option<UmemPartition>>,
    /// Per-logical-partition registry IDs used for constant-time owner resolution.
    /// This stores one entry per configured UMEM group
    pub frame_partition_maps: Vec<UmemPartitionMap>,
    pub umem_addr: [Option<usize>; MAX_UMEM],
}

impl SystemBus {
    /// Builds the fixed-index directory for the supplied stable partitions.
    pub fn partition_directory(
        partitions: &[UmemPartition],
    ) -> Result<Vec<Option<UmemPartition>>, String> {
        let mut directory = vec![None; MAX_PARTITIONS];
        for partition in partitions {
            if partition.partition_id >= MAX_PARTITIONS {
                return Err(format!(
                    "partition ID {} exceeds directory capacity {}",
                    partition.partition_id, MAX_PARTITIONS
                ));
            }
            if partition.local_end < partition.local_start {
                return Err(format!(
                    "partition {} has an inverted local range [{}, {})",
                    partition.partition_id, partition.local_start, partition.local_end
                ));
            }
            if directory[partition.partition_id].is_some() {
                return Err(format!(
                    "duplicate partition ID {}",
                    partition.partition_id
                ));
            }
            directory[partition.partition_id] = Some(*partition);
        }
        Ok(directory)
    }

    pub fn frame_partition_maps(
        partitions: &[UmemPartition],
        frame_counts: &[u32],
        partition_counts: &[u32],
    ) -> Result<Vec<UmemPartitionMap>, String> {
        let mut maps: Vec<UmemPartitionMap> = frame_counts
            .iter()
            .enumerate()
            .map(|(group_id, &frame_count)| {
                let partition_count = partition_counts.get(group_id).copied().unwrap_or(0);
                if partition_count == 0 || frame_count % partition_count != 0 {
                    return UmemPartitionMap::default();
                }

                UmemPartitionMap {
                    partition_size: frame_count / partition_count,
                    partition_ids: vec![None; partition_count as usize],
                }
            })
            .collect();

        for partition in partitions {
            if partition.partition_id >= MAX_PARTITIONS {
                return Err(format!(
                    "partition ID {} exceeds directory capacity {}",
                    partition.partition_id, MAX_PARTITIONS
                ));
            }

            let Some(map) = maps.get_mut(partition.umem_group_id) else {
                continue;
            };
            if map.partition_size == 0 {
                continue;
            }

            let frame_count = frame_counts[partition.umem_group_id];
            let local_start = partition.local_start.min(frame_count);
            let local_end = partition.local_end.min(frame_count);
            if local_start >= local_end {
                continue;
            }

            let first_slot = (local_start / map.partition_size) as usize;
            let end_slot = local_end.div_ceil(map.partition_size) as usize;
            for slot in first_slot..end_slot.min(map.partition_ids.len()) {
                if let Some(existing_partition_id) = map.partition_ids[slot] {
                    return Err(format!(
                        "logical UMEM group {} slot {} is assigned to registry partitions {} and {}",
                        partition.umem_group_id,
                        slot,
                        existing_partition_id,
                        partition.partition_id
                    ));
                }
                map.partition_ids[slot] = Some(partition.partition_id as u8);
            }
        }

        Ok(maps)
    }

    /// Builds the compact ownership lookup used by an RX socket for every
    /// received descriptor. Partition configuration is immutable after setup.
    pub fn frame_owner_lookup(&self, umem_group_id: usize) -> FrameOwnerLookup {
        let Some(map) = self.frame_partition_maps.get(umem_group_id) else {
            return FrameOwnerLookup::default();
        };
        if map.partition_size == 0 {
            return FrameOwnerLookup::default();
        }

        let slots = map
            .partition_ids
            .iter()
            .map(|partition_id| {
                let partition_id = (*partition_id)? as usize;
                let partition = self.partition_directory.get(partition_id)?.as_ref()?;
                Some(FramePartitionOwner {
                    local_start: partition.local_start,
                    local_end: partition.local_end,
                    worker_id: partition.worker_id,
                })
            })
            .collect();

        FrameOwnerLookup {
            partition_size: map.partition_size,
            partition_size_shift: map.partition_size.trailing_zeros(),
            partition_size_is_power_of_two: map.partition_size.is_power_of_two(),
            partition_size_reciprocal: (u64::from(u32::MAX) + 1) / u64::from(map.partition_size),
            slots,
        }
    }

    /// Resolves a UMEM-local frame index to its frame token and owning worker.
    #[inline]
    pub fn resolve_local_frame_idx(
        &self,
        umem_group_id: usize,
        local_idx: u32,
    ) -> Option<ResolvedLocalFrame> {
        let map = self.frame_partition_maps.get(umem_group_id)?;
        if map.partition_size == 0 {
            return None;
        }
        let slot = (local_idx / map.partition_size) as usize;
        let partition_id = *map.partition_ids.get(slot)?.as_ref()? as usize;
        let partition = self.partition_directory.get(partition_id)?.as_ref()?;
        if local_idx < partition.local_start || local_idx >= partition.local_end {
            return None;
        }

        Some(ResolvedLocalFrame {
            frame_token: FrameToken::new(umem_group_id as u32, local_idx),
            worker_id: partition.worker_id,
        })
    }
}

/// SAFETY: `FrameToken` is `Send`, so the cross-worker queues are also `Send`.
unsafe impl Send for SystemBus {}

/// Directives tell the scheduler where the batch should go next.
pub enum Directive {
    /// Pass the entire batch to the next node in the DAG.
    Next(NodeIndex),
    /// The batch has been split (e.g., by a Router).
    /// The Vec contains (next node index, sub-batch).
    Split(Vec<(NodeIndex, Batch)>),
    /// Keep the batch and resume at this node on the next worker iteration.
    /// The scheduler suspends ingress and packet-producing timers until it drains.
    Retry(NodeIndex),
    /// The batch reached a sink (TX) or was fully dropped.
    Stop,
}

/// Compact, allocation-free reference to a node used by the scheduler.
///
/// `NodeId` remains the owning identity used for configuration and logging;
/// directives only need its stable numeric index to dispatch a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct NodeIndex(pub u32);

impl From<u32> for NodeIndex {
    fn from(index: u32) -> Self {
        Self(index)
    }
}

impl From<NodeIndex> for usize {
    fn from(index: NodeIndex) -> Self {
        index.0 as usize
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeId {
    pub index: u32,
    pub id: String,
}

impl NodeId {
    pub fn new(index: u32, id: String) -> Self {
        Self { index, id }
    }
}

impl From<NodeId> for NodeIndex {
    fn from(node_id: NodeId) -> Self {
        Self(node_id.index)
    }
}

impl From<&NodeId> for NodeIndex {
    fn from(node_id: &NodeId) -> Self {
        Self(node_id.index)
    }
}

impl From<NodeId> for usize {
    fn from(node_id: NodeId) -> Self {
        node_id.index as usize
    }
}

impl From<&NodeId> for usize {
    fn from(node_id: &NodeId) -> Self {
        node_id.index as usize
    }
}

impl Display for NodeId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> std::fmt::Result {
        // 1. Build your custom string
        let output = format!("{}: {}", self.index, self.id);

        // 2. Let the formatter apply the, e.g., {:20} or {:>20} rules!
        f.pad(&output)
    }
}

/// Result of handling a control-plane event on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlEventResult {
    /// The node accepted and applied the event.
    Handled,
    /// The opcode is supported, but the payload failed validation.
    InvalidPayload,
    /// The node does not implement the opcode.
    Unsupported,
}

pub trait Node: Send + std::any::Any {
    fn id(&self) -> &NodeId;

    /// The core logic of the node.
    /// It modifies the batch in-place (RTC efficiency).
    fn process(&mut self, batch: &mut Batch) -> Directive;

    /// Control-path for timers (defaults to doing nothing)
    fn requires_timers(&self) -> bool {
        false
    }
    fn poll_timers(&mut self, _batch: &mut Batch, _current_tsc: u64) -> Directive {
        Directive::Stop // Default implementation does nothing
    }

    /// do we have a control channel (defaults to doing nothing)
    fn requires_control_events(&self) -> bool {
        false
    }

    /// called by the scheduler when a control event is received for this node (defaults to doing nothing)
    fn handle_control_event(&mut self, _event: &ControlEvent) -> ControlEventResult {
        ControlEventResult::Unsupported
    }

    /// called before startup, e.g., rx nodes can replenish the fill queue
    fn prepare(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn processed_packets(&self) -> u64;

    fn full_batch_count(&self) -> Option<u32> {
        None
    }

    #[cfg(feature = "profiling")]
    fn profiling_cycles(&self) -> u64 {
        0
    }
}

///no support of cloning here, because we use Arc
#[derive(Debug)]
pub struct ControlEvent {
    /// address pattern like "w0/*/rx_node" or "*/*/*/WasmEngine"
    /// The format is: {worker}/{pipeline}/{node_name}/{node_type}
    /// Missing trailing segments are implicitly treated as wildcards.
    pub address_pattern: String,
    pub opcode: u32,
    pub payload: Vec<u8>,
}
