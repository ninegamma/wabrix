use super::XdpSocketConfig;
use crate::toml_parser::TxService;
use crate::{Batch, BatchTx};
use core::mem::MaybeUninit;
use rustix::event::{poll, PollFd, PollFlags};
use spin::Mutex;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::sync::Arc;
use wabrix_api::MAX_BATCH_SIZE;
use wabrix_base::frame_registry::{get_worker_frame_registry, FrameToken};
use wabrix_base::interface::Pdu;
use wabrix_base::SystemBus;
use xsk_core::{CompQueue, FillQueue, FrameDesc, TxQueue, Umem};

const LOG_INTERVAL_C_F_QUEUE_PACKETS: usize = 100;
const DEFAULT_MAX_TX_IN_FLIGHT: usize = 768;
const MAX_TX_SERVICE_PASSES: usize = 8;

/// Bound queued + NIC-owned frames independently of the allocated ring size.
/// A ring-sized backlog costs milliseconds; a burst-sized window keeps work
/// close to the NIC and also keeps POLLOUT writable on ordinary-sized rings.
/// Config may pin the window to a fixed frame count for batch-size experiments.
fn tx_inflight_limit(ring_size: usize, batch_len: usize, configured_limit: Option<u32>) -> usize {
    configured_limit
        .map(|limit| limit as usize)
        .unwrap_or_else(|| batch_len.clamp(64, DEFAULT_MAX_TX_IN_FLIGHT))
        .min((ring_size / 2).max(1))
        .min(ring_size)
}

fn tx_admission_slots(
    ring_size: usize,
    free_slots: usize,
    submitted: usize,
    completed: usize,
    limit: usize,
) -> usize {
    // Include hardware/CQ residency, not just descriptors still in the TX ring.
    let outstanding = submitted
        .saturating_sub(completed)
        .max(ring_size.saturating_sub(free_slots));
    free_slots.min(limit.saturating_sub(outstanding))
}

#[derive(Clone, Copy)]
enum TxServicePhase {
    BeforeSubmit,
    AfterSubmit,
    Idle,
}

/// Keep nanosecond precision: xsk-core's poll wrapper accepts milliseconds.
fn poll_tx_fd(fd: BorrowedFd<'_>, timeout_ns: u64) -> std::io::Result<bool> {
    let mut fds = [PollFd::new(&fd, PollFlags::OUT)];
    let timeout = rustix::time::Timespec {
        tv_sec: 0,
        // Socket config validation limits this to less than one second.
        tv_nsec: timeout_ns as _,
    };
    Ok(poll(&mut fds, Some(&timeout))? > 0)
}

#[cfg(feature = "profiling")]
#[derive(Default)]
pub(super) struct TxQueueProfile {
    calls: u64,
    input_packets: u64,
    submitted_packets: u64,
    unsubmitted_packets: u64,
    partial_batches: u64,
    zero_submission_batches: u64,
    descriptor_shortfalls: u64,
    produce_short_batches: u64,
    free_slots_histogram: [u64; 6],
    post_poll_free_slots_histogram: [u64; 6],
    busy_poll_calls: u64,
    early_poll_calls: u64,
    busy_poll_progress: u64,
    busy_poll_no_progress: u64,
    busy_poll_freed_slots: u64,
    busy_poll_errors: u64,
    idle_calls: u64,
    idle_poll_calls: u64,
    post_submit_services: u64,
    admission_limited_calls: u64,
    inflight_limit_max: usize,
    inflight_high_watermark: usize,
    wakeup_checks: u64,
    wakeup_calls: u64,
    wakeup_errors: u64,
    cq_drain_calls: u64,
    cq_empty_calls: u64,
    cq_completed_frames: u64,
    cq_max_batch: usize,
    cq_unresolved_frames: u64,
    cq_return_queue_full: u64,
    tx_submit_cycles: u64,
    cq_drain_cycles: u64,
}

#[cfg(feature = "profiling")]
#[inline(always)]
fn read_tsc() -> u64 {
    // SAFETY: The dataplane targets x86_64 CPUs with the TSC instruction available.
    unsafe { core::arch::x86_64::_rdtsc() }
}

#[cfg(feature = "profiling")]
#[inline(always)]
fn free_slot_bucket(free_slots: usize) -> usize {
    match free_slots {
        0 => 0,
        1..=127 => 1,
        128..=255 => 2,
        256..=511 => 3,
        512..=1023 => 4,
        _ => 5,
    }
}

pub struct XSocketTx {
    /// Worker that owns this TX half. This may differ from the RX owner.
    pub(super) worker_id: usize,
    pub(super) umem: Arc<Umem>,
    pub(super) comp_descs_helper: Vec<u64>,
    pub(super) comp_queue: Arc<Mutex<CompQueue>>,
    pub(super) tx_queue: Arc<Mutex<TxQueue>>,
    pub(super) _fill_queue_keepalive: Arc<Mutex<FillQueue>>,
    pub(super) bus: Arc<SystemBus>,
    pub(super) config: Arc<XdpSocketConfig>,
    pub(super) total_consumed: usize,
    pub(super) last_logged_block: usize,  // helper for logging
    pub(super) total_sent_packets: usize, // helper for logging
    #[cfg(feature = "profiling")]
    pub(super) profile: TxQueueProfile,
}

impl BatchTx for XSocketTx {
    fn transmit_batch(&mut self, batch: &mut Batch) -> anyhow::Result<usize> {
        // Reclaim completions even on an empty batch so idle TX frees frames.
        self.drain_completion_queue();

        let original_batch_len = batch.len();
        #[cfg(feature = "profiling")]
        {
            self.profile.calls += 1;
        }
        #[cfg(feature = "profiling")]
        let tx_start_cycles = read_tsc();

        if original_batch_len == 0 {
            // Generation can stop with descriptors still queued or a full CQ.
            // Periodic empty calls reclaim CQ space and service that final tail.
            let result = self.service_idle_tx();
            #[cfg(feature = "profiling")]
            self.record_submission(tx_start_cycles, 0, 0, 0);
            result?;
            return Ok(0);
        }
        let mut tx_guard = self.tx_queue.lock();
        let napi_busy_poll = self.config.poll_mode == "napi_busy_poll";
        let ring_size = self.config.tx_queue_size as usize;
        let inflight_limit =
            tx_inflight_limit(ring_size, original_batch_len, self.config.tx_inflight_limit);
        let mut free_slots = if napi_busy_poll {
            // Exact occupancy avoids both admitting a large backlog and
            // retrying against an unnecessarily stale consumer cache line.
            tx_guard.nb_free_exact() as usize
        } else {
            tx_guard.nb_free(original_batch_len as u32) as usize
        };
        #[cfg(feature = "profiling")]
        {
            self.profile.free_slots_histogram[free_slot_bucket(free_slots)] += 1;
            if napi_busy_poll {
                self.profile.inflight_limit_max =
                    self.profile.inflight_limit_max.max(inflight_limit);
            }
        }

        let mut available = if napi_busy_poll {
            tx_admission_slots(
                ring_size,
                free_slots,
                self.total_sent_packets,
                self.total_consumed,
                inflight_limit,
            )
        } else {
            free_slots
        };
        let has_outstanding_tx =
            self.total_sent_packets > self.total_consumed || free_slots < ring_size;
        // A configured cap can be smaller than the burst. Submit its first
        // portion immediately when the window is empty; polling first in that
        // case adds a syscall without creating any room.
        if napi_busy_poll && available < original_batch_len && has_outstanding_tx {
            drop(tx_guard);
            if let Err(error) = self.service_queued_napi_tx(TxServicePhase::BeforeSubmit) {
                #[cfg(feature = "profiling")]
                self.record_submission(tx_start_cycles, original_batch_len, 0, 0);
                return Err(error.into());
            }
            tx_guard = self.tx_queue.lock();
            free_slots = tx_guard.nb_free_exact() as usize;
            available = tx_admission_slots(
                ring_size,
                free_slots,
                self.total_sent_packets,
                self.total_consumed,
                inflight_limit,
            );
        } else if !napi_busy_poll && free_slots == 0 {
            #[cfg(feature = "profiling")]
            {
                self.profile.wakeup_calls += 1;
            }
            if let Err(error) = tx_guard.wakeup() {
                #[cfg(feature = "profiling")]
                {
                    self.profile.wakeup_errors += 1;
                }
                drop(tx_guard);
                #[cfg(feature = "profiling")]
                self.record_submission(tx_start_cycles, original_batch_len, 0, 0);
                return Err(error.into());
            }
            available = tx_guard.nb_free(original_batch_len as u32) as usize;
        }

        #[cfg(feature = "profiling")]
        if napi_busy_poll && available < original_batch_len {
            self.profile.admission_limited_calls += 1;
        }
        if available == 0 {
            drop(tx_guard);
            #[cfg(feature = "profiling")]
            self.record_submission(tx_start_cycles, original_batch_len, 0, 0);
            return Ok(0);
        }

        let count_to_send = original_batch_len.min(available);
        let mut valid_to_send = 0;
        // Only initialize descriptors that will be submitted, avoiding a
        // MAX_BATCH_SIZE-sized memset for small bursts.
        let mut descs = [MaybeUninit::<FrameDesc>::uninit(); MAX_BATCH_SIZE];

        let my_umem_addr = self.umem.as_ptr() as usize;
        let my_umem_id = self.config.umem_config.group_id;
        let registry_ptr = get_worker_frame_registry();

        // Slice iteration avoids Option handling and per-PDU indexing checks.
        // Group IDs identify the UMEM directly, saving a SystemBus pointer chase
        // on the common path where packets already belong to this TX UMEM.
        for pdu in batch.iter_mut().take(count_to_send) {
            if pdu.umem_group_id() as usize != my_umem_id {
                if registry_ptr.is_null() {
                    break;
                }
                let headroom = pdu.w.headroom();
                let len = pdu.w.data_len();
                // UMEM groups may use different frame sizes. Preserve the
                // unsent suffix if this packet cannot fit the destination.
                if headroom > self.config.umem_config.frame_size as usize
                    || len as usize > self.config.umem_config.frame_size as usize - headroom
                {
                    log::warn!("TX packet does not fit destination UMEM {}", my_umem_id);
                    break;
                }

                // Allocate just a frame token: allocate_pdus_into creates a
                // MAX_BATCH_SIZE temporary even for a single foreign packet.
                // Constructing its PDU here avoids that per-packet stack work.
                let mut tokens = [FrameToken::new(0, 0)];
                // SAFETY: TLS points to this worker's live registry. End the
                // mutable borrow before dropping the old PDU, whose destructor
                // can access the same registry to release its original frame.
                let (allocated, owner) = unsafe {
                    let registry = &mut *registry_ptr;
                    (
                        registry.allocate_batch_into(my_umem_id, &mut tokens),
                        registry.worker_id,
                    )
                };
                if allocated == 0 {
                    break;
                }
                let frame_size_log2 = self.config.umem_config.frame_size_log2;
                let frame_addr =
                    (u64::from(tokens[0].frame_index()) << frame_size_log2) + headroom as u64;
                let new_pdu = Pdu::new(
                    FrameDesc::new(frame_addr).with_length(len),
                    tokens[0].umem_id(),
                    owner as u8,
                    Arc::as_ptr(&self.bus),
                    frame_size_log2,
                );

                // SAFETY: The source PDU owns a live packet in its mapped UMEM;
                // the destination is a newly allocated frame in a different
                // UMEM. The fit check bounds the destination write, and the
                // distinct mappings guarantee non-overlapping byte ranges.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        pdu.w.data_ptr(pdu.umem_addr()),
                        new_pdu.w.data_ptr(my_umem_addr),
                        len as usize,
                    );
                }
                // Normal PDU drop returns the foreign frame to its owner.
                *pdu = new_pdu;
            }

            descs[valid_to_send].write(pdu.to_frame_desc());
            valid_to_send += 1;
        }

        if valid_to_send == 0 {
            drop(tx_guard);
            #[cfg(feature = "profiling")]
            self.record_submission(tx_start_cycles, original_batch_len, 0, count_to_send);
            return Ok(0);
        }

        // SAFETY: Only the initialized prefix is exposed as FrameDesc values.
        let descs = unsafe {
            std::slice::from_raw_parts(descs.as_ptr().cast::<FrameDesc>(), valid_to_send)
        };
        // SAFETY: Every descriptor belongs to this queue's UMEM, and the batch
        // owns these frames until submission. Only the submitted prefix is
        // forgotten below; the NIC owns those frames until CQ completion.
        let sent = unsafe { tx_guard.produce(descs) };

        // NAPI mode explicitly services the posted burst below. Other modes
        // still need the ordinary NEED_WAKEUP notification after submission.
        #[cfg(feature = "profiling")]
        {
            if !napi_busy_poll {
                self.profile.wakeup_checks += 1;
            }
        }
        let wakeup_result = if !napi_busy_poll && tx_guard.needs_wakeup() {
            #[cfg(feature = "profiling")]
            {
                self.profile.wakeup_calls += 1;
            }
            let result = tx_guard.wakeup();
            #[cfg(feature = "profiling")]
            if result.is_err() {
                self.profile.wakeup_errors += 1;
            }
            result
        } else {
            Ok(())
        };
        drop(tx_guard);
        self.total_sent_packets += sent;
        #[cfg(feature = "profiling")]
        if napi_busy_poll {
            self.profile.inflight_high_watermark = self
                .profile
                .inflight_high_watermark
                .max(self.total_sent_packets.saturating_sub(self.total_consumed));
        }

        // Commit ownership before any CQ drain: completed frames can be reused
        // immediately by their owning worker. Error cleanup must never still
        // see those submitted PDUs in this batch.
        let mut result = finish_tx_submission(batch, sent, wakeup_result);
        if result.is_ok() && napi_busy_poll && sent > 0 {
            result = self
                .service_queued_napi_tx(TxServicePhase::AfterSubmit)
                .map(|()| sent)
                .map_err(Into::into);
        }
        #[cfg(feature = "profiling")]
        {
            if sent < valid_to_send {
                self.profile.produce_short_batches += 1;
            }
            self.record_submission(
                tx_start_cycles,
                original_batch_len,
                sent,
                count_to_send.saturating_sub(valid_to_send),
            );
        }

        result
    }

    fn sink_id(&self) -> String {
        self.config.interface.clone()
    }
}

/// Commit NIC ownership before propagating a fallible kernel wakeup.
fn finish_tx_submission(
    batch: &mut Batch,
    sent: usize,
    wakeup_result: std::io::Result<()>,
) -> anyhow::Result<usize> {
    if sent == batch.len() {
        // The usual full-burst path just clears the logical length, avoiding
        // moving each 64-byte PDU through a drain iterator to forget it.
        batch.set_count(0);
    } else if sent > 0 {
        // Preserve packet order and ownership of the unsent suffix.
        for pdu in batch.drain(..sent) {
            std::mem::forget(pdu);
        }
    }
    wakeup_result?;
    Ok(sent)
}

impl XSocketTx {
    #[cfg(feature = "profiling")]
    fn record_submission(
        &mut self,
        start_cycles: u64,
        offered: usize,
        submitted: usize,
        descriptor_shortfall: usize,
    ) {
        self.profile.tx_submit_cycles += read_tsc().saturating_sub(start_cycles);
        self.profile.input_packets += offered as u64;
        self.profile.submitted_packets += submitted as u64;
        self.profile.unsubmitted_packets += offered.saturating_sub(submitted) as u64;
        if offered > submitted {
            self.profile.partial_batches += 1;
        }
        if offered > 0 && submitted == 0 {
            self.profile.zero_submission_batches += 1;
        }
        self.profile.descriptor_shortfalls += descriptor_shortfall as u64;
    }

    /// Rebind this half to the worker that takes ownership of it.
    pub(crate) fn assign_worker_id(&mut self, worker_id: usize) {
        self.worker_id = worker_id;
    }

    fn service_napi_tx(&self, tx: &mut TxQueue) -> std::io::Result<()> {
        match self.config.tx_service {
            TxService::Sendto => tx.wakeup(),
            TxService::Poll => {
                // SAFETY: tx owns its live socket for this entire call. Borrow
                // the descriptor only while that xsk-core queue is borrowed.
                let fd = unsafe { BorrowedFd::borrow_raw(tx.fd().as_raw_fd()) };
                // Readiness is not progress: a partial ring can accept packets
                // without reaching POLLOUT's half-empty threshold. The caller
                // always drains CQ and rechecks ring capacity after this call.
                poll_tx_fd(fd, self.config.napi_poll_timeout_ns).map(|_| ())
            }
        }
    }

    /// Drive small batches promptly instead of waiting for a large ring to fill.
    /// A finite pass budget and early exit on no progress preserve worker fairness.
    fn service_queued_napi_tx(&mut self, phase: TxServicePhase) -> std::io::Result<()> {
        let ring_size = self.config.tx_queue_size as usize;
        for _ in 0..MAX_TX_SERVICE_PASSES {
            let mut tx = self.tx_queue.lock();
            let free_before = tx.nb_free_exact() as usize;
            if free_before == ring_size && self.total_consumed >= self.total_sent_packets {
                break;
            }
            let completed_before = self.total_consumed;
            #[cfg(feature = "profiling")]
            let idle = matches!(phase, TxServicePhase::Idle);
            #[cfg(feature = "profiling")]
            {
                if idle {
                    self.profile.idle_poll_calls += 1;
                } else {
                    self.profile.busy_poll_calls += 1;
                    if free_before > 0 {
                        self.profile.early_poll_calls += 1;
                    }
                    if matches!(phase, TxServicePhase::AfterSubmit) {
                        self.profile.post_submit_services += 1;
                    }
                }
                if self.config.tx_service == TxService::Sendto {
                    self.profile.wakeup_calls += 1;
                }
            }
            let result = self.service_napi_tx(&mut tx);
            drop(tx);
            if let Err(error) = result {
                #[cfg(feature = "profiling")]
                {
                    self.profile.busy_poll_errors += 1;
                    if self.config.tx_service == TxService::Sendto {
                        self.profile.wakeup_errors += 1;
                    }
                }
                return Err(error);
            }
            self.drain_completion_queue();
            let free_after = self.tx_queue.lock().nb_free_exact() as usize;
            let freed_slots = free_after.saturating_sub(free_before);
            let progress = freed_slots > 0 || self.total_consumed > completed_before;
            #[cfg(feature = "profiling")]
            if !idle {
                self.profile.post_poll_free_slots_histogram[free_slot_bucket(free_after)] += 1;
                self.profile.busy_poll_freed_slots += freed_slots as u64;
                if progress {
                    self.profile.busy_poll_progress += 1;
                } else {
                    self.profile.busy_poll_no_progress += 1;
                }
            }
            if !progress {
                break;
            }
        }
        // The phase is used only by the optional profiling counters.
        #[cfg(not(feature = "profiling"))]
        let _ = phase;
        Ok(())
    }

    /// The caller already drained the CQ. Service any descriptors left in the
    /// TX ring, even if the generator no longer routes batches to this sink.
    fn service_idle_tx(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "profiling")]
        {
            self.profile.idle_calls += 1;
        }
        if self.config.poll_mode == "napi_busy_poll" {
            return self
                .service_queued_napi_tx(TxServicePhase::Idle)
                .map_err(Into::into);
        }
        let mut tx = self.tx_queue.lock();
        // Read the consumer only on this infrequent maintenance path. A stale
        // cached count could cause needless syscalls after the queue is empty.
        if tx.nb_free_exact() == self.config.tx_queue_size {
            return Ok(());
        }
        if tx.needs_wakeup() {
            #[cfg(feature = "profiling")]
            {
                self.profile.wakeup_calls += 1;
            }
            let result = tx.wakeup();
            drop(tx);
            #[cfg(feature = "profiling")]
            if result.is_err() {
                self.profile.wakeup_errors += 1;
            }
            result?;
            self.drain_completion_queue();
        }
        Ok(())
    }

    /// Consumes frames that the NIC has finished transmitting.
    fn drain_completion_queue(&mut self) -> usize {
        #[cfg(feature = "profiling")]
        {
            self.profile.cq_drain_calls += 1;
        }
        #[cfg(feature = "profiling")]
        let cq_start_cycles = read_tsc();
        let consumed = {
            let mut cq = self.comp_queue.lock();
            // SAFETY: The guard serializes access to the shared CQ and the
            // helper buffer is writable. Addresses are resolved in this CQ's
            // UMEM below before frames are returned to their owning workers.
            unsafe { cq.consume(&mut self.comp_descs_helper) }
        };

        // Empty completions are common; return before registry access or
        // diagnostics. The CQ lock has already been released.
        if consumed == 0 {
            #[cfg(feature = "profiling")]
            {
                self.profile.cq_empty_calls += 1;
                self.profile.cq_drain_cycles += read_tsc().saturating_sub(cq_start_cycles);
            }
            return 0;
        }
        self.total_consumed += consumed;
        #[cfg(feature = "profiling")]
        {
            self.profile.cq_completed_frames += consumed as u64;
            self.profile.cq_max_batch = self.profile.cq_max_batch.max(consumed);
        }

        // Skip diagnostic division and bookkeeping when tracing is disabled.
        if log::log_enabled!(log::Level::Trace) {
            let current_block = self.total_consumed / LOG_INTERVAL_C_F_QUEUE_PACKETS;
            if current_block > self.last_logged_block {
                log::trace!(
                    "Worker {}, I/f {}, Queue {}: Drained {} frames from completion queue",
                    self.worker_id,
                    self.config.interface,
                    self.config.queue_id,
                    self.total_consumed
                );
                self.last_logged_block = current_block;
            }
        }

        let frame_size_log2 = self.config.umem_config.frame_size_log2;
        let umem_id = self.config.umem_config.group_id;
        // Fetch TLS once per burst instead of once per completion. No PDU is
        // dropped while this borrow is live, so release cannot reborrow TLS.
        // SAFETY: The TLS pointer is null or points to this worker's live,
        // exclusively accessed registry. as_mut handles the null fallback.
        let mut registry = unsafe { get_worker_frame_registry().as_mut() };

        for &addr in &self.comp_descs_helper[..consumed] {
            // Shift the 64-bit byte offset before narrowing; UMEM mappings can
            // exceed 4 GiB even though their frame indices still fit in u32.
            let local_idx = (addr >> frame_size_log2) as u32;
            let Some(frame) = self.bus.resolve_local_frame_idx(umem_id, local_idx) else {
                #[cfg(feature = "profiling")]
                {
                    self.profile.cq_unresolved_frames += 1;
                }
                log::warn!(
                    "drain_completion_queue: no frame token for UMEM {}, local frame {}",
                    umem_id,
                    local_idx
                );
                continue;
            };
            if let Some(registry) = registry.as_mut() {
                if frame.worker_id == registry.worker_id {
                    registry.release_local(frame.frame_token);
                    continue;
                }
            }
            // Shared completion rings may contain another worker's frames;
            // always route those through the owning worker's SystemBus slot.
            if self.bus.bus_senders[frame.worker_id]
                .push(frame.frame_token)
                .is_err()
            {
                #[cfg(feature = "profiling")]
                {
                    self.profile.cq_return_queue_full += 1;
                }
                log::error!(
                    "CRITICAL: return queue full, frame token {} leaked!",
                    frame.frame_token
                );
            }
        }
        #[cfg(feature = "profiling")]
        {
            self.profile.cq_drain_cycles += read_tsc().saturating_sub(cq_start_cycles);
        }
        consumed
    }
}
impl Drop for XSocketTx {
    fn drop(&mut self) {
        #[cfg(feature = "profiling")]
        {
            let tx_cycles_per_input = self
                .profile
                .tx_submit_cycles
                .checked_div(self.profile.input_packets)
                .unwrap_or(0);
            let tx_cycles_per_submitted = self
                .profile
                .tx_submit_cycles
                .checked_div(self.profile.submitted_packets)
                .unwrap_or(0);
            let cq_cycles_per_completion = self
                .profile
                .cq_drain_cycles
                .checked_div(self.profile.cq_completed_frames)
                .unwrap_or(0);
            log::info!(
                "TX profile {} queue {}: calls={}, input={}, submitted={}, unsubmitted={}, partial_batches={}, zero_submission_batches={}, free_slots_hist[0,1-127,128-255,256-511,512-1023,>=1024]={:?}, post_service_free_slots_hist={:?}, descriptor_shortfalls={}, produce_short_batches={}, tx_submit_cycles={}, cycles/input_packet={}, cycles/submitted_packet={}, napi_service[mode={},calls={},early={},post_submit={},progress={},no_progress={},freed_slots={},errors={}], tx_window[limit_max={},inflight_max={},limited_calls={}], idle[calls={},services={}], wakeup[checks={},calls={},errors={}]",
                self.config.interface,
                self.config.queue_id,
                self.profile.calls,
                self.profile.input_packets,
                self.profile.submitted_packets,
                self.profile.unsubmitted_packets,
                self.profile.partial_batches,
                self.profile.zero_submission_batches,
                self.profile.free_slots_histogram,
                self.profile.post_poll_free_slots_histogram,
                self.profile.descriptor_shortfalls,
                self.profile.produce_short_batches,
                self.profile.tx_submit_cycles,
                tx_cycles_per_input,
                tx_cycles_per_submitted,
                self.config.tx_service,
                self.profile.busy_poll_calls,
                self.profile.early_poll_calls,
                self.profile.post_submit_services,
                self.profile.busy_poll_progress,
                self.profile.busy_poll_no_progress,
                self.profile.busy_poll_freed_slots,
                self.profile.busy_poll_errors,
                self.profile.inflight_limit_max,
                self.profile.inflight_high_watermark,
                self.profile.admission_limited_calls,
                self.profile.idle_calls,
                self.profile.idle_poll_calls,
                self.profile.wakeup_checks,
                self.profile.wakeup_calls,
                self.profile.wakeup_errors,
            );
            log::info!(
                "TX CQ profile {} queue {}: drain_calls={}, empty_calls={}, completed_frames={}, max_completion_batch={}, unresolved_frames={}, return_queue_full={}, drain_cycles={}, cycles/completion={}",
                self.config.interface,
                self.config.queue_id,
                self.profile.cq_drain_calls,
                self.profile.cq_empty_calls,
                self.profile.cq_completed_frames,
                self.profile.cq_max_batch,
                self.profile.cq_unresolved_frames,
                self.profile.cq_return_queue_full,
                self.profile.cq_drain_cycles,
                cq_cycles_per_completion,
            );
        }
        log::debug!(
            "RUST DROP: XSocketTx (Queue {}) dropping. Refs remaining -> FQ: {}, CQ: {}, TX: {}",
            self.config.queue_id,
            Arc::strong_count(&self._fill_queue_keepalive),
            Arc::strong_count(&self.comp_queue),
            Arc::strong_count(&self.tx_queue)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_queue::ArrayQueue;
    use wabrix_base::frame_registry::MAX_UMEM;

    fn with_test_batch(test: impl FnOnce(&SystemBus, &mut Batch)) {
        // These PDUs have real backing storage and a live bus, but tests only
        // exercise ownership transfer; they never submit to a hardware ring.
        let memory = [0u8; 4 * 2048];
        let mut umem_addr = [None; MAX_UMEM];
        umem_addr[0] = Some(memory.as_ptr() as usize);
        let bus = SystemBus {
            bus_senders: vec![Arc::new(ArrayQueue::new(8))],
            partition_directory: Vec::new(),
            frame_partition_maps: Vec::new(),
            umem_addr,
        };
        let mut batch = Batch::new();
        for i in 0..4 {
            batch
                .push(Pdu::new(FrameDesc::new(i * 2048), 0, 0, &bus, 11))
                .expect("test batch has capacity");
        }
        test(&bus, &mut batch);
    }

    #[test]
    fn full_submission_keeps_nic_owned_frames_out_of_return_queue() {
        with_test_batch(|bus, batch| {
            assert_eq!(finish_tx_submission(batch, 4, Ok(())).unwrap(), 4);
            assert!(batch.is_empty());
            batch.bulk_drop();
            assert!(bus.bus_senders[0].is_empty());
        });
    }

    #[test]
    fn partial_submission_preserves_unsent_order_and_ownership() {
        with_test_batch(|bus, batch| {
            assert_eq!(finish_tx_submission(batch, 2, Ok(())).unwrap(), 2);
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0].frame_index(), 2);
            assert_eq!(batch[1].frame_index(), 3);
            assert!(bus.bus_senders[0].is_empty());

            batch.bulk_drop();
            assert_eq!(bus.bus_senders[0].pop(), Some(FrameToken::new(0, 2)));
            assert_eq!(bus.bus_senders[0].pop(), Some(FrameToken::new(0, 3)));
            assert!(bus.bus_senders[0].is_empty());
        });
    }

    #[test]
    fn wakeup_error_after_partial_submission_only_returns_unsent_frames() {
        with_test_batch(|bus, batch| {
            let result =
                finish_tx_submission(batch, 2, Err(std::io::Error::other("wakeup failed")));
            assert!(result.is_err());
            assert_eq!(batch.len(), 2);

            // Explicit cleanup (e.g. shutdown) must only return unsent frames,
            // even when a wakeup failed after submission.
            batch.clear();
            assert_eq!(bus.bus_senders[0].pop(), Some(FrameToken::new(0, 2)));
            assert_eq!(bus.bus_senders[0].pop(), Some(FrameToken::new(0, 3)));
            assert!(bus.bus_senders[0].is_empty());
        });
    }

    #[test]
    fn wakeup_error_after_full_submission_leaves_no_frames_to_recycle() {
        with_test_batch(|bus, batch| {
            assert!(
                finish_tx_submission(batch, 4, Err(std::io::Error::other("wakeup failed")))
                    .is_err()
            );
            assert!(batch.is_empty());
            batch.clear();
            assert!(bus.bus_senders[0].is_empty());
        });
    }

    #[test]
    fn zero_submission_preserves_all_frames_for_cleanup() {
        with_test_batch(|bus, batch| {
            assert_eq!(finish_tx_submission(batch, 0, Ok(())).unwrap(), 0);
            assert_eq!(batch.len(), 4);
            batch.bulk_drop();
            for i in 0..4 {
                assert_eq!(bus.bus_senders[0].pop(), Some(FrameToken::new(0, i)));
            }
            assert!(bus.bus_senders[0].is_empty());
        });
    }

    #[test]
    fn tx_window_is_burst_sized_independently_of_large_ring_capacity() {
        assert_eq!(tx_inflight_limit(32768, 192, None), 192);
        assert_eq!(tx_inflight_limit(65536, 192, None), 192);
        assert_eq!(tx_inflight_limit(32768, 768, None), 768);
        assert_eq!(tx_inflight_limit(1024, 768, None), 512);
        assert_eq!(tx_inflight_limit(64, 192, None), 32);
        assert_eq!(tx_inflight_limit(32768, 1, None), 64);
        assert_eq!(tx_inflight_limit(1, 1, None), 1);
    }

    #[test]
    fn tx_admission_counts_hardware_owned_frames_even_when_the_ring_is_empty() {
        let ring = 32768;
        let limit = tx_inflight_limit(ring, 192, None);
        assert_eq!(tx_admission_slots(ring, ring, 192, 0, limit), 0);
        assert_eq!(tx_admission_slots(ring, ring, 192, 64, limit), 64);
        assert_eq!(tx_admission_slots(ring, ring, 192, 192, limit), 192);
        // A pre-existing large backlog must drain before admitting more data.
        assert_eq!(tx_admission_slots(ring, 8192, 24576, 0, limit), 0);
    }

    #[test]
    fn tx_admission_never_grows_a_queued_or_hardware_backlog_past_the_window() {
        let ring = 32768;
        let limit = tx_inflight_limit(ring, 192, None);
        for queued in 0..=ring {
            for nic_owned in [0, 64, 256, 512] {
                let outstanding = queued + nic_owned;
                let free = ring - queued;
                let admitted = tx_admission_slots(ring, free, outstanding, 0, limit);
                assert!(admitted <= free);
                if outstanding >= limit {
                    assert_eq!(admitted, 0);
                } else {
                    assert!(outstanding + admitted <= limit);
                }
            }
        }
    }

    #[test]
    fn tx_poll_timeout_is_not_an_error_and_socket_stays_usable() {
        use std::io::{Read, Write};
        use std::os::fd::AsFd;
        use std::os::unix::net::UnixStream;

        let (mut writer, mut reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        reader.set_nonblocking(true).unwrap();
        let mut buffer = [0u8; 8192];
        let mut written = 0;
        loop {
            match writer.write(&buffer) {
                Ok(0) => panic!("socket stopped accepting bytes before filling"),
                Ok(count) => written += count,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("socket write failed: {error}"),
            }
        }
        // A timeout simply means no POLLOUT indication. TX must still recheck
        // ring capacity rather than treat this as a failed submission.
        assert!(!poll_tx_fd(writer.as_fd(), 2_050).unwrap());

        let mut read = 0;
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => read += count,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("socket read failed: {error}"),
            }
        }
        assert_eq!(read, written);
        assert!(poll_tx_fd(writer.as_fd(), 2_050).unwrap());
    }
}
