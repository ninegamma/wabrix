use crate::interface::Pdu;
use crate::{RuntimeUmemConfig, SystemBus, UmemPartition};
use core::cell::Cell;
use core::mem::MaybeUninit;
use crossbeam_queue::ArrayQueue;
use log::debug;
use std::sync::Arc;
use wabrix_api::MAX_BATCH_SIZE;
use xsk_core::Umem;

/// Identifies a frame by its UMEM group and UMEM-local frame index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct FrameToken {
    // The high bit of umem_id is reserved for the queue-only retain command.
    umem_id: u32,
    frame_index: u32,
}

const RETAIN_COMMAND_BIT: u32 = 1 << 31;

/// Number of foreign TX completions grouped into one cross-worker queue item.
pub const FRAME_TOKEN_BATCH_CAPACITY: usize = 8;

/// A compact group of release tokens from one UMEM in a TX completion burst.
/// Storing one UMEM ID plus frame indices keeps a batch smaller than eight tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameTokenBatch {
    umem_id: u32,
    frame_indices: [u32; FRAME_TOKEN_BATCH_CAPACITY],
    len: u8,
}

impl FrameTokenBatch {
    pub const CAPACITY: usize = FRAME_TOKEN_BATCH_CAPACITY;

    #[inline]
    pub fn new() -> Self {
        Self {
            umem_id: 0,
            frame_indices: [0; FRAME_TOKEN_BATCH_CAPACITY],
            len: 0,
        }
    }

    #[inline(always)]
    pub fn push(&mut self, token: FrameToken) -> bool {
        let len = self.len as usize;
        if len == FRAME_TOKEN_BATCH_CAPACITY
            || token.is_retain_command()
            || (len > 0 && token.umem_id() != self.umem_id)
        {
            return false;
        }
        if len == 0 {
            self.umem_id = token.umem_id();
        }
        self.frame_indices[len] = token.frame_index();
        self.len += 1;
        true
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len as usize
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub fn is_full(&self) -> bool {
        self.len() == Self::CAPACITY
    }

    #[inline(always)]
    pub fn token_at(&self, index: usize) -> FrameToken {
        debug_assert!(index < self.len());
        FrameToken {
            umem_id: self.umem_id,
            frame_index: self.frame_indices[index],
        }
    }
}

impl Default for FrameTokenBatch {
    fn default() -> Self {
        Self::new()
    }
}

/// A per-worker FIFO item: ordinary lifecycle commands remain single tokens,
/// while TX completion bursts can return several tokens in one queue operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameReturnItem {
    Single(FrameToken),
    Batch(FrameTokenBatch),
}

impl FrameToken {
    #[inline(always)]
    pub fn new(umem_id: u32, frame_index: u32) -> Self {
        assert!(
            umem_id < MAX_UMEM as u32,
            "UMEM ID uses reserved command bits"
        );
        Self {
            umem_id: umem_id & !RETAIN_COMMAND_BIT,
            frame_index,
        }
    }

    #[inline(always)]
    pub fn umem_id(self) -> u32 {
        self.umem_id & !RETAIN_COMMAND_BIT
    }

    #[inline(always)]
    pub fn frame_index(self) -> u32 {
        self.frame_index
    }

    #[inline(always)]
    pub(crate) fn with_retain_command(mut self) -> Self {
        self.umem_id |= RETAIN_COMMAND_BIT;
        self
    }

    #[inline(always)]
    pub(crate) fn is_retain_command(self) -> bool {
        self.umem_id & RETAIN_COMMAND_BIT != 0
    }

    #[inline(always)]
    pub(crate) fn without_command(mut self) -> Self {
        self.umem_id &= !RETAIN_COMMAND_BIT;
        self
    }
}

impl core::fmt::Display for FrameToken {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            formatter,
            "umem {} frame {}",
            self.umem_id(),
            self.frame_index()
        )
    }
}

// Thread-local storage for the worker's frame registry pointer
// This allows XSocketRx/Tx to access the worker's registry without storing it in each socket
thread_local! {
    static WORKER_FRAME_REGISTRY: Cell<*mut FrameRegistry> = const { Cell::new(std::ptr::null_mut()) };
    static TSC_FREQUENCY: Cell<u64> = const { Cell::new(0) };
    static TSC_START: Cell<u64> = const { Cell::new(0) };
}

/// Set the TSC frequency and start timestamp for the current thread
pub fn set_tsc_frequency(freq: u64, start_tsc: u64) {
    TSC_FREQUENCY.with(|f| f.set(freq));
    TSC_START.with(|s| s.set(start_tsc));
}

/// Get the TSC frequency for the current thread
pub fn get_tsc_frequency() -> u64 {
    TSC_FREQUENCY.with(|f| f.get())
}

/// Get the TSC start timestamp for the current thread
pub fn get_tsc_start() -> u64 {
    TSC_START.with(|s| s.get())
}

/// Set the worker's frame registry for the current thread
/// Must be called before any socket operations
pub fn set_worker_frame_registry(registry: *mut FrameRegistry) {
    WORKER_FRAME_REGISTRY.with(|r| r.set(registry));
}

/// Get the worker's frame registry for the current thread
pub fn get_worker_frame_registry() -> *mut FrameRegistry {
    WORKER_FRAME_REGISTRY.with(|r| r.get())
}

/// Number of addressable frame-registry partitions.
pub const MAX_PARTITIONS: usize = 1 << 8;

/// Capacity of each worker's return queue.
/// Must be large enough to absorb cross-worker frame returns without dropping.
pub const RETURN_QUEUE_CAPACITY: usize = 65536;

/// Maximum number of distinct UMEM groups supported by fixed UMEM-group-indexed tables.
pub const MAX_UMEM: usize = 128;
const _: () = assert!(MAX_UMEM <= u8::MAX as usize + 1);

/// Per-UMEM partition data within a worker's registry.
/// `free_stash` holds UMEM group and UMEM-local frame-index pairs.
/// `refcounts` is indexed by local_idx - `refcount_start`.
pub struct PartitionData {
    /// First UMEM-relative frame represented by `refcounts`.
    refcount_start: u32,
    /// One counter per frame owned by this partition. Keeping this partition-local avoids
    /// allocating a counter for every frame in the UMEM when a worker owns only a subrange.
    refcounts: Vec<u16>,
    /// Frame tokens available for allocation.
    free_stash: Vec<FrameToken>,
}

impl PartitionData {
    /// Converts a UMEM-relative frame index to an index in this partition's compact
    /// refcount array. Returns `None` for a frame that does not belong to the partition.
    #[inline(always)]
    fn refcount_index(&self, local_idx: u32) -> Option<usize> {
        let idx = local_idx.checked_sub(self.refcount_start)? as usize;
        (idx < self.refcounts.len()).then_some(idx)
    }
}

/// Per-worker frame registry information
/// One registry per worker thread, shared by all sockets in that worker
/// Supports multiple UMEM groups per worker as per Multi-Umem Static Partitioning model
pub struct FrameRegistry {
    pub worker_id: usize,
    /// Indexed by umem_id (0..MAX_UMEM). None = this worker has no partition in that UMEM.
    pub registry_map: Vec<Option<PartitionData>>,
    /// UMEM groups with a registry entry, used to avoid scanning empty slots in hot-path totals.
    active_umem_ids: Vec<usize>,
    /// Ordered lockless lifecycle queue; single-token entries use the high UMEM-ID bit for retains.
    return_queue: Arc<ArrayQueue<FrameReturnItem>>,
    /// Remainder of a popped batch when the per-tick token budget is reached.
    pending_return_batch: Option<FrameTokenBatch>,
    pending_return_batch_offset: usize,
    /// System bus for frame lifecycle management
    pub bus: Arc<SystemBus>,
    /// Indexed by umem_id (0..MAX_UMEM).
    pub umem_configs: Vec<Option<Arc<RuntimeUmemConfig>>>,
    /// Indexed by umem_id (0..MAX_UMEM). Runtime physical memory mappings.
    pub active_umems: Vec<Option<Arc<Umem>>>,
    /// Error counter for throttled logging
    error_count: std::sync::atomic::AtomicUsize,
}

impl FrameRegistry {
    /// Create a new FrameRegistry for a worker with multiple UMEM partitions
    /// partitions: Vec of (umem_group_id, UmemPartition) tuples
    pub fn new(
        worker_id: usize,
        partitions: Vec<(usize, UmemPartition)>,
        return_queue: Arc<ArrayQueue<FrameReturnItem>>,
        bus: Arc<SystemBus>,
        umem_configs: Vec<Option<Arc<RuntimeUmemConfig>>>,
    ) -> Self {
        let mut registry_map: Vec<Option<PartitionData>> = (0..MAX_UMEM).map(|_| None).collect();

        debug!(
            "Creating FrameRegistry for worker {} with {} UMEM partition(s)",
            worker_id,
            partitions.len()
        );

        for (umem_group_id, partition) in partitions {
            let umem_config = umem_configs[umem_group_id]
                .as_ref()
                .expect("FrameRegistry::new: missing RuntimeUmemConfig for UMEM group");

            let group_start = umem_config.group_start_frame_idx;
            let frame_count = umem_config.frame_count as usize;

            // Convert absolute partition range to UMEM-relative local indices
            let local_start = partition.start_idx - group_start;
            let local_end = partition.end_idx - group_start;
            let partition_size = (local_end - local_start) as usize;

            let free_stash: Vec<FrameToken> = (local_start..local_end)
                .map(|frame_index| FrameToken::new(umem_group_id as u32, frame_index))
                .collect();

            debug!(
                "  Worker {}: UMEM group {} partition - {} frames, local range [{}, {}), refcounts reduced from full UMEM size {}",
                worker_id, umem_group_id, partition_size, local_start, local_end, frame_count
            );

            registry_map[umem_group_id] = Some(PartitionData {
                refcount_start: local_start,
                refcounts: vec![0u16; partition_size],
                free_stash,
            });
        }

        // Build this once so total_free_frames() only visits groups assigned to this worker.
        let active_umem_ids = registry_map
            .iter()
            .enumerate()
            .filter_map(|(umem_id, partition)| partition.as_ref().map(|_| umem_id))
            .collect();

        Self {
            worker_id,
            registry_map,
            active_umem_ids,
            return_queue,
            pending_return_batch: None,
            pending_return_batch_offset: 0,
            bus,
            umem_configs,
            active_umems: vec![None; MAX_UMEM],
            error_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[inline]
    pub fn process_returns(&mut self) {
        // Track TOTAL processed items (both releases and retains)
        let mut processed_count = 0;

        // Strictly bound the drain loop to prevent latency spikes
        const MAX_PROCESS_PER_TICK: usize = 512;
        while processed_count < MAX_PROCESS_PER_TICK {
            if self.pending_return_batch.is_some() {
                let offset = self.pending_return_batch_offset;
                let batch = self.pending_return_batch.as_ref().unwrap();
                let batch_len = batch.len();
                let queued_token = batch.token_at(offset);
                self.release_local(queued_token);
                processed_count += 1;
                self.pending_return_batch_offset += 1;
                if self.pending_return_batch_offset == batch_len {
                    self.pending_return_batch = None;
                    self.pending_return_batch_offset = 0;
                }
                continue;
            }

            let Some(item) = self.return_queue.pop() else {
                break;
            };
            match item {
                FrameReturnItem::Single(queued_token) => {
                    self.process_return_token(queued_token);
                    processed_count += 1;
                }
                FrameReturnItem::Batch(batch) => {
                    if batch.is_empty() {
                        processed_count += 1;
                    } else {
                        self.pending_return_batch = Some(batch);
                        self.pending_return_batch_offset = 0;
                    }
                }
            }
        }

        if processed_count > 0 && log::log_enabled!(log::Level::Trace) {
            let total_free: usize = self
                .registry_map
                .iter()
                .filter_map(|e| e.as_ref())
                .map(|p| p.free_stash.len())
                .sum();
            log::trace!(
                "Worker {}: Processed {} frame commands, total free frames: {}",
                self.worker_id,
                processed_count,
                total_free
            );
        }
    }

    /// Logs an error message with throttling: prints first 10 errors, then every 1000th.
    /// Returns the current error count (after incrementing).
    #[inline]
    fn log_error_throttled(&self, msg: &str) -> usize {
        let count = self.error_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        if count <= 10 || count.is_multiple_of(1000) {
            log::error!("[Error #{}] {}", count, msg);
        }
        count
    }

    #[inline(always)]
    fn process_return_token(&mut self, queued_token: FrameToken) {
        let frame_token = queued_token.without_command();
        if queued_token.is_retain_command() {
            self.retain_local(frame_token);
        } else {
            self.release_local(frame_token);
        }
    }

    fn retain_local(&mut self, frame_token: FrameToken) {
        let umem_id = frame_token.umem_id() as usize;
        let Some(partition_data) = self.registry_map.get_mut(umem_id).and_then(Option::as_mut)
        else {
            self.log_error_throttled(&format!(
                "Worker {}: retain for unassigned UMEM group {}",
                self.worker_id, umem_id
            ));
            return;
        };
        let Some(refcount_idx) = partition_data.refcount_index(frame_token.frame_index()) else {
            self.log_error_throttled(&format!(
                "Worker {}: retain for frame {:?} outside its partition",
                self.worker_id, frame_token
            ));
            return;
        };
        // SAFETY: refcount_index verifies the frame belongs to this partition.
        unsafe { *partition_data.refcounts.get_unchecked_mut(refcount_idx) += 1 };
    }

    /// Releases a frame back to the worker's frame registry.
    ///
    /// # Parameters
    /// * `frame_token` - UMEM group and UMEM-local frame index.
    #[inline]
    pub fn release_local(&mut self, frame_token: FrameToken) {
        let umem_id = frame_token.umem_id() as usize;
        // 2. Direct Vec index — O(1) with no hash computation
        if let Some(partition_data) = self.registry_map.get_mut(umem_id).and_then(Option::as_mut) {
            let Some(idx) = partition_data.refcount_index(frame_token.frame_index()) else {
                self.log_error_throttled(&format!(
                    "Worker {}: frame local_idx={} is outside UMEM {} partition",
                    self.worker_id, frame_token.frame_index(), umem_id
                ));
                return;
            };

            unsafe {
                // SAFETY: refcount_index verifies that idx is within this partition's
                // compact refcounts vector.
                let refcount = partition_data.refcounts.get_unchecked_mut(idx);

                if *refcount == 0 {
                    self.log_error_throttled(&format!(
                        "🔥 CRITICAL: Prevented Double-Free of frame local_idx={} in UMEM {} on worker {} (return_queue_depth={})!",
                        frame_token.frame_index(), umem_id, self.worker_id, self.return_queue.len()
                    ));
                    return;
                }

                *refcount -= 1;
                if *refcount == 0 {
                    partition_data.free_stash.push(frame_token);
                }
            }
        } else {
            self.log_error_throttled(&format!(
                "Worker {}: partition data not found for UMEM group {}!",
                self.worker_id, umem_id
            ));
        }
    }

    /// Allocates up to `dst.len()` frames from the specific UMEM partition.
    /// Writes frame token directly into the provided slice.
    /// Returns the number of frames successfully allocated.
    pub fn allocate_batch_into(&mut self, umem_id: usize, dst: &mut [FrameToken]) -> usize {
        if let Some(registry) = self.registry_map.get_mut(umem_id).and_then(Option::as_mut) {
            let stash = &mut registry.free_stash;

            let available = stash.len();
            let to_take = std::cmp::min(available, dst.len());

            if to_take == 0 {
                log::warn!(
                    "Worker {}: Starvation! No frames available in UMEM {}",
                    self.worker_id,
                    umem_id
                );
                return 0;
            }

            // FAST PATH: Bulk memory copy
            let start_idx = available - to_take;
            dst[..to_take].copy_from_slice(&stash[start_idx..]);

            // Mark all allocated frames as actively owned (refcount = 1).
            for &frame_token in &dst[..to_take] {
                let refcount_idx = (frame_token.frame_index() - registry.refcount_start) as usize;
                unsafe {
                    // SAFETY: `dst` was copied from this partition's free_stash.
                    *registry.refcounts.get_unchecked_mut(refcount_idx) = 1;
                }
            }

            stash.truncate(start_idx);

            to_take
        } else {
            self.log_error_throttled(&format!(
                "Worker {} tried to alloc from unassigned UMEM {}",
                self.worker_id, umem_id
            ));
            0
        }
    }

    /// Allocates up to `count` frames from the specific UMEM partition.
    /// Returns a vector of frame tokens.
    pub fn allocate_batch(&mut self, umem_id: usize, count: usize) -> Vec<FrameToken> {
        if let Some(registry) = self.registry_map.get_mut(umem_id).and_then(Option::as_mut) {
            let mut frame_tokens = Vec::with_capacity(count);
            let stash = &mut registry.free_stash;

            let available = stash.len();
            let to_take = std::cmp::min(available, count);

            for _ in 0..to_take {
                let frame_token = stash.pop().unwrap();
                frame_tokens.push(frame_token);

                let refcount_idx = frame_token.frame_index() - registry.refcount_start;
                registry.refcounts[refcount_idx as usize] = 1;
            }

            if frame_tokens.is_empty() {
                log::trace!(
                    "Worker {}: Starvation! No frames available in UMEM {}",
                    self.worker_id,
                    umem_id
                );
            }

            frame_tokens
        } else {
            self.log_error_throttled(&format!(
                "Worker {} tried to alloc from unassigned UMEM {}",
                self.worker_id, umem_id
            ));
            Vec::new()
        }
    }

    /// Whether any worker-owned UMEM partition is below its free-frame reserve.
    /// Each reserve is one quarter of that partition's frames, rounded up and
    /// capped at 8192; empty partitions do not trigger reclamation.
    #[inline]
    pub fn has_low_free_frames(&self) -> bool {
        // Scale the reserve to the actual worker-owned pool so small partitions
        // do not force a cross-thread queue probe on every receive call. Check
        // each group independently: frames in another UMEM cannot refill it.
        self.active_umem_ids.iter().any(|&umem_id| {
            self.registry_map[umem_id]
                .as_ref()
                .is_some_and(|partition| {
                    let reserve = partition.refcounts.len().div_ceil(4).min(8192);
                    partition.free_stash.len() < reserve
                })
        })
    }

    /// Get total number of free frames across all UMEM partitions
    pub fn total_free_frames(&self) -> usize {
        self.active_umem_ids
            .iter()
            .map(|&umem_id| {
                self.registry_map[umem_id]
                    .as_ref()
                    .map_or(0, |partition| partition.free_stash.len())
            })
            .sum()
    }

    /* Disabled .legacy_src API; retained for reference while allocation uses caller-provided slots.
        /// Allocates frames and creates PDUs for them
        ///
        /// # Arguments
        /// * `umem_id` - The UMEM group ID to allocate from
        /// * `count` - Number of PDUs to create
        ///
        /// # Returns
        /// A vector of PDUs ready to be filled with packet data
        pub fn allocate_pdus(&mut self, umem_id: usize, count: usize) -> Vec<crate::interface::Pdu> {
            use crate::interface::Pdu;
            use xsk_core::FrameDesc;

            let umem_config = if let Some(config) = self.umem_configs[umem_id].as_ref() {
                config.clone()
            } else {
                self.log_error_throttled(&format!(
                    "Worker {} tried to allocate PDUs from unknown UMEM {}",
                    self.worker_id, umem_id
                ));
                return Vec::new();
            };

            let frame_tokens = self.allocate_batch(umem_id, count);
            if frame_tokens.is_empty() {
                return Vec::new();
            }

            let active_umem = match self.active_umems[umem_id].as_ref() {
                Some(handle) => handle,
                None => {
                    self.log_error_throttled(&format!(
                        "Worker {} lacks physical memory mapping for UMEM {}",
                        self.worker_id, umem_id
                    ));
                    return Vec::new();
                }
            };

            let _umem_base_ptr = active_umem.as_ptr();
            let system_bus = &*self.bus as *const SystemBus;
            let frame_size_log2 = umem_config.frame_size_log2;
            let headroom = umem_config.head_room as u64;

            let mut pdus = Vec::with_capacity(frame_tokens.len());

            for &frame_token in &frame_tokens {
                let local_idx = frame_token.frame_index();
                let frame_addr = (local_idx as u64) << frame_size_log2;
                let desc = FrameDesc::new(frame_addr + headroom);

                let pdu = Pdu::new(
                    desc,
                    frame_token.umem_id(),
                    self.worker_id as u8,
                    system_bus,
                    frame_size_log2,
                );

                pdus.push(pdu);
            }

            pdus
        }
    */

    /// Allocates up to `dst.len()` frames from the specific UMEM partition and creates PDUs.
    /// Writes the PDUs directly into the provided slice.
    /// Returns the number of PDUs successfully allocated.
    pub fn allocate_pdus_into(&mut self, umem_id: usize, dst: &mut [MaybeUninit<Pdu>]) -> usize {
        use crate::interface::Pdu;
        use xsk_core::FrameDesc;

        // Extract values before the mutable borrow in allocate_batch_into
        let (_umem_base_ptr, frame_size_log2, headroom) = {
            let umem_config = if let Some(config) = self.umem_configs[umem_id].as_ref() {
                config
            } else {
                self.log_error_throttled(&format!(
                    "Worker {} tried to allocate PDUs from unknown UMEM {}",
                    self.worker_id, umem_id
                ));
                return 0;
            };

            let active_umem = match self.active_umems[umem_id].as_ref() {
                Some(handle) => handle,
                None => {
                    self.log_error_throttled(&format!(
                        "Worker {} lacks physical memory mapping for UMEM {}",
                        self.worker_id, umem_id
                    ));
                    return 0;
                }
            };

            (
                active_umem.as_ptr(),
                umem_config.frame_size_log2,
                umem_config.head_room as u64,
            )
        };

        // STACK ALLOCATION: zero overhead, stays in L1 cache
        #[repr(align(64))]
        struct AlignedBatch([FrameToken; MAX_BATCH_SIZE]);
        let mut aligned_buffer = AlignedBatch([FrameToken::new(0, 0); MAX_BATCH_SIZE]);
        let frame_tokens = &mut aligned_buffer.0;

        let req_len = std::cmp::min(dst.len(), MAX_BATCH_SIZE);
        let allocated = self.allocate_batch_into(umem_id, &mut frame_tokens[..req_len]);

        if allocated == 0 {
            return 0;
        }

        let system_bus = &*self.bus as *const SystemBus;

        let dst_slice = &mut dst[..allocated];
        let src_slice = &frame_tokens[..allocated];

        for (dst_slot, &frame_token) in dst_slice.iter_mut().zip(src_slice.iter()) {
            let local_idx = frame_token.frame_index();
            let frame_addr = (local_idx as u64) << frame_size_log2;
            let desc = FrameDesc::new(frame_addr + headroom);

            dst_slot.write(Pdu::new(
                desc,
                frame_token.umem_id(),
                self.worker_id as u8,
                system_bus,
                frame_size_log2,
            ));
        }

        allocated
    }

    /// Pre-faults all frames in the registry to eliminate demand paging latency
    pub fn warm_up_umem_partitions(&mut self) {
        for partition_data in self.registry_map.iter().flatten() {
            // Iterate over all frames in the free stash
            // Use volatile writes to prevent the compiler from optimizing the loop away
            for &frame_token in &partition_data.free_stash {
                let umem_id = frame_token.umem_id() as usize;
                let local_idx = frame_token.frame_index();

                let Some(umem_config) = self.umem_configs.get(umem_id).and_then(Option::as_ref)
                else {
                    debug!(
                        "Worker {} cannot warm up UMEM {}: no runtime configuration",
                        self.worker_id, umem_id
                    );
                    continue;
                };

                let Some(umem) = self.active_umems.get(umem_id).and_then(Option::as_ref) else {
                    debug!(
                        "Worker {} cannot warm up UMEM {}: no active mapping",
                        self.worker_id, umem_id
                    );
                    continue;
                };

                // Calculate physical UMEM offset
                let offset = ((local_idx as u64) << umem_config.frame_size_log2)
                    + umem_config.head_room as u64;

                unsafe {
                    let frame_ptr = umem.as_ptr().cast_mut().add(offset as usize);
                    core::ptr::write_volatile(frame_ptr, 0x00);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry_with_frame_counts(frame_counts: &[u32]) -> FrameRegistry {
        let queue = Arc::new(ArrayQueue::new(8));
        let partitions: Vec<_> = frame_counts
            .iter()
            .enumerate()
            .map(|(umem_group_id, &frame_count)| UmemPartition {
                partition_id: umem_group_id,
                worker_id: 0,
                umem_group_id,
                start_idx: 0,
                end_idx: frame_count,
                local_start: 0,
                local_end: frame_count,
            })
            .collect();
        let configs = frame_counts
            .iter()
            .enumerate()
            .map(|(group_id, &frame_count)| {
                Some(Arc::new(RuntimeUmemConfig {
                    group_id,
                    frame_size: 2048,
                    frame_size_log2: 11,
                    frame_count,
                    head_room: 128,
                    fq_size: 1,
                    cq_size: 1,
                    group_start_frame_idx: 0,
                    partitions: 1,
                }))
            })
            .collect();
        let bus = Arc::new(SystemBus {
            bus_senders: vec![queue.clone()],
            partition_directory: SystemBus::partition_directory(&partitions).unwrap(),
            frame_partition_maps: SystemBus::frame_partition_maps(
                &partitions,
                frame_counts,
                &vec![1; frame_counts.len()],
            )
            .unwrap(),
            umem_addr: [None; MAX_UMEM],
        });
        FrameRegistry::new(
            0,
            partitions
                .into_iter()
                .map(|partition| (partition.umem_group_id, partition))
                .collect(),
            queue,
            bus,
            configs,
        )
    }

    #[test]
    fn reclaim_reserve_scales_to_the_worker_pool_and_recovers_after_returns() {
        for (frame_count, reserve) in [
            (1, 1),
            (4, 1),
            (5, 2),
            (1024, 256),
            (4096, 1024),
            (8192, 2048),
            (32768, 8192),
            (65536, 8192),
        ] {
            let mut registry = registry_with_frame_counts(&[frame_count]);
            assert!(!registry.has_low_free_frames());

            let mut held = vec![FrameToken::new(0, 0); (frame_count - reserve) as usize];
            assert_eq!(registry.allocate_batch_into(0, &mut held), held.len());
            assert_eq!(registry.total_free_frames(), reserve as usize);
            assert!(!registry.has_low_free_frames());

            let mut last = [FrameToken::new(0, 0); 1];
            assert_eq!(registry.allocate_batch_into(0, &mut last), 1);
            assert!(registry.has_low_free_frames());

            registry
                .return_queue
                .push(FrameReturnItem::Single(last[0]))
                .unwrap();
            registry.process_returns();
            assert!(!registry.has_low_free_frames());
            for token in held {
                registry.release_local(token);
            }
            assert_eq!(registry.total_free_frames(), frame_count as usize);
        }
    }

    #[test]
    fn reclaim_detects_a_depleted_partition_despite_a_large_total_reserve() {
        let mut registry = registry_with_frame_counts(&[65536, 1024]);
        let mut held = [FrameToken::new(0, 0); 769];
        assert_eq!(registry.allocate_batch_into(1, &mut held), held.len());
        assert!(registry.total_free_frames() > 8192);
        assert!(registry.has_low_free_frames());

        for token in held {
            registry.release_local(token);
        }
        assert!(!registry.has_low_free_frames());
    }

    #[test]
    fn reclaim_ignores_workers_without_partitions() {
        assert!(!registry_with_frame_counts(&[]).has_low_free_frames());
    }

    #[test]
    fn frame_token_command_bit_preserves_identity_and_size() {
        let token = FrameToken::new(17, u32::MAX);
        let queued_retain = token.with_retain_command();

        assert_eq!(core::mem::size_of::<FrameToken>(), 8);
        assert_eq!(token.umem_id(), 17);
        assert!(!token.is_retain_command());
        assert_eq!(queued_retain.umem_id(), 17);
        assert_eq!(queued_retain.frame_index(), u32::MAX);
        assert!(queued_retain.is_retain_command());
        assert_eq!(queued_retain.without_command(), token);
    }

    #[test]
    fn queued_retain_command_updates_refcount() {
        let partition = UmemPartition {
            partition_id: 0,
            worker_id: 0,
            umem_group_id: 0,
            start_idx: 0,
            end_idx: 1,
            local_start: 0,
            local_end: 1,
        };
        let queue = Arc::new(ArrayQueue::new(8));
        let config = Arc::new(RuntimeUmemConfig {
            group_id: 0,
            frame_size: 2048,
            frame_size_log2: 11,
            frame_count: 1,
            head_room: 128,
            fq_size: 1,
            cq_size: 1,
            group_start_frame_idx: 0,
            partitions: 1,
        });
        let partitions = [partition];
        let bus = Arc::new(SystemBus {
            bus_senders: vec![queue.clone()],
            partition_directory: SystemBus::partition_directory(&partitions)
                .expect("valid test partition directory"),
            frame_partition_maps: SystemBus::frame_partition_maps(&partitions, &[1], &[1])
                .expect("valid test frame partition maps"),
            umem_addr: [None; MAX_UMEM],
        });
        let mut registry = FrameRegistry::new(
            0,
            vec![(0, partition)],
            queue.clone(),
            bus,
            vec![Some(config)],
        );

        let frame_token = registry.allocate_batch(0, 1)[0];
        assert_eq!(registry.total_free_frames(), 0);

        queue
            .push(FrameReturnItem::Single(frame_token.with_retain_command()))
            .expect("retain command should fit in the test queue");
        registry.process_returns();

        registry.release_local(frame_token);
        assert_eq!(registry.total_free_frames(), 0);
        registry.release_local(frame_token);
        assert_eq!(registry.total_free_frames(), 1);
    }
}
