use super::XdpSocketConfig;
use crate::toml_parser::TxService;
use crate::{Batch, BatchTx};
use core::mem::MaybeUninit;
use rustix::event::{poll, PollFd, PollFlags};
use spin::Mutex;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::sync::Arc;
use wabrix_api::MAX_BATCH_SIZE;
use wabrix_base::frame_registry::{
    get_worker_frame_registry, FrameRegistry, FrameReturnItem, FrameToken, FrameTokenBatch,
};
use wabrix_base::interface::Pdu;
use wabrix_base::SystemBus;
use xsk_core::{CompQueue, FillQueue, FrameDesc, TxQueue, Umem};

const LOG_INTERVAL_C_F_QUEUE_PACKETS: usize = 100;
const DEFAULT_MAX_TX_IN_FLIGHT: usize = 768;
const MAX_TX_SERVICE_PASSES: usize = 2;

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

/// True when reaping completions could unblock admission: in-flight frames are
/// already within one more batch of the configured window. Used to skip the
/// post-submit service (which peeks and drains the completion queue) whenever a
/// full next batch would still fit, so we do not pay an empty CQ peek per submit.
#[inline]
fn admission_needs_drain(
    outstanding: usize,
    ring_size: usize,
    batch_len: usize,
    configured_limit: Option<u32>,
) -> bool {
    let limit = tx_inflight_limit(ring_size, batch_len, configured_limit);
    // Drain only when a full next batch would breach the window.
    outstanding.saturating_add(batch_len) >= limit
}

#[derive(Clone, Copy)]
enum TxServicePhase {
    BeforeSubmit,
    AfterSubmit,
    Idle,
}

/// Keep nanosecond precision: xsk-core's poll wrapper accepts milliseconds.
#[inline]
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
    empty_calls: u64,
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
struct PollPassProgress {
    free_after: usize,
    freed_slots: usize,
    made_progress: bool,
}

#[cfg(feature = "profiling")]
impl TxQueueProfile {
    #[inline(always)]
    fn record_call(&mut self) {
        self.calls += 1;
    }

    #[inline(always)]
    fn record_free_slots(
        &mut self,
        free_slots: usize,
        napi_busy_poll: bool,
        inflight_limit: usize,
    ) {
        self.free_slots_histogram[free_slot_bucket(free_slots)] += 1;
        if napi_busy_poll {
            self.inflight_limit_max = self.inflight_limit_max.max(inflight_limit);
        }
    }

    #[inline(always)]
    fn record_admission_limited(&mut self) {
        self.admission_limited_calls += 1;
    }

    #[inline(always)]
    fn record_wakeup(&mut self, checked: bool, attempted: bool, failed: bool) {
        self.wakeup_checks += checked as u64;
        self.wakeup_calls += attempted as u64;
        self.wakeup_errors += failed as u64;
    }

    #[inline(always)]
    fn record_inflight_high_watermark(&mut self, outstanding: usize) {
        self.inflight_high_watermark = self.inflight_high_watermark.max(outstanding);
    }

    #[inline(always)]
    fn record_produce_short_batch(&mut self, was_short: bool) {
        self.produce_short_batches += was_short as u64;
    }

    #[inline(always)]
    fn record_submission(&mut self, start_cycles: u64, offered: usize, submitted: usize) {
        self.tx_submit_cycles += read_tsc().saturating_sub(start_cycles);
        self.input_packets += offered as u64;
        self.submitted_packets += submitted as u64;
        self.unsubmitted_packets += offered.saturating_sub(submitted) as u64;
        self.partial_batches += (offered > submitted) as u64;
        self.zero_submission_batches += (offered > 0 && submitted == 0) as u64;
    }

    #[inline(always)]
    fn record_descriptor_shortfall(&mut self, count: usize) {
        self.descriptor_shortfalls += count as u64;
    }

    #[inline(always)]
    fn record_poll_pass(
        &mut self,
        phase: TxServicePhase,
        free_before: usize,
        sendto: bool,
        progress: Option<PollPassProgress>,
    ) {
        let idle = matches!(phase, TxServicePhase::Idle);
        if idle {
            self.idle_poll_calls += 1;
        } else {
            self.busy_poll_calls += 1;
            self.early_poll_calls += (free_before > 0) as u64;
            self.post_submit_services += matches!(phase, TxServicePhase::AfterSubmit) as u64;
        }
        self.wakeup_calls += sendto as u64;

        let Some(progress) = progress else {
            self.busy_poll_errors += 1;
            self.wakeup_errors += sendto as u64;
            return;
        };
        if !idle {
            self.post_poll_free_slots_histogram[free_slot_bucket(progress.free_after)] += 1;
            self.busy_poll_freed_slots += progress.freed_slots as u64;
            if progress.made_progress {
                self.busy_poll_progress += 1;
            } else {
                self.busy_poll_no_progress += 1;
            }
        }
    }

    #[inline(always)]
    fn record_idle_call(&mut self) {
        self.idle_calls += 1;
    }

    #[inline(always)]
    fn record_completion_drain_start(&mut self) {
        self.cq_drain_calls += 1;
    }

    #[inline(always)]
    fn record_completion_drain_result(&mut self, consumed: usize) {
        if consumed == 0 {
            self.cq_empty_calls += 1;
        } else {
            self.cq_completed_frames += consumed as u64;
            self.cq_max_batch = self.cq_max_batch.max(consumed);
        }
    }

    #[inline(always)]
    fn record_completion_drain_cycles(&mut self, elapsed_cycles: u64) {
        self.cq_drain_cycles += elapsed_cycles;
    }

    #[inline(always)]
    fn record_unresolved_completion(&mut self) {
        self.cq_unresolved_frames += 1;
    }

    #[inline(always)]
    fn record_return_queue_full(&mut self) {
        self.cq_return_queue_full += 1;
    }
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
    /// Per-owner staging buffers used to coalesce remote completion returns.
    pub(super) completion_return_batches: Vec<FrameTokenBatch>,
    pub(super) config: Arc<XdpSocketConfig>,
    pub(super) total_consumed: usize,
    pub(super) last_logged_block: usize,  // helper for logging
    pub(super) total_sent_packets: usize, // helper for logging
    #[cfg(feature = "profiling")]
    pub(super) profile: TxQueueProfile,
}

impl BatchTx for XSocketTx {
    fn transmit_batch(&mut self, batch: &mut Batch) -> anyhow::Result<usize> {
        self.drain_completion_queue();

        #[cfg(feature = "profiling")]
        {
            self.profile.record_call();
        }
        #[cfg(feature = "profiling")]
        let tx_start_cycles = read_tsc();

        if batch.is_empty() {
            #[cfg(feature = "profiling")]
            {
                self.profile.empty_calls += 1;
            }
            // Generation can stop with descriptors still queued or a full CQ.
            // Periodic empty calls reclaim CQ space and service that final tail.
            let result = self.service_idle_tx();
            #[cfg(feature = "profiling")]
            self.profile.record_submission(tx_start_cycles, 0, 0);
            result?;
            return Ok(0);
        }
        if self.config.poll_mode == "napi_busy_poll" {
            self.transmit_batch_napi(batch)
        } else {
            self.transmit_batch_userspace(batch)
        }
    }

    fn sink_id(&self) -> String {
        self.config.interface.clone()
    }
}

impl XSocketTx {

    /// NAPI busy-poll transmit path. Exact ring occupancy drives admission so
    /// the poll loop only runs when it can actually make room.
    fn transmit_batch_napi(
        &mut self,
        batch: &mut Batch,
    ) -> anyhow::Result<usize> {
        // Snapshot the originally requested length once at entry; the batch is
        // drained/cleared on submit, so admission and profiling below must use
        // this original value rather than re-reading a mutated batch.
        let batch_len = batch.len();
        #[cfg(feature = "profiling")]
        let tx_start_cycles = read_tsc();
        #[cfg(not(feature = "profiling"))]
        let _tx_start_cycles: u64 = 0;
        // Snapshot the in-flight counters once and reuse them for admission
        // and the backlog probe below; nothing mutates them before produce, so
        // re-reading the fields would only add a load on every batch.
        let submitted = self.total_sent_packets;
        let completed = self.total_consumed;
        let ring_size = self.config.tx_queue_size as usize;
        let inflight_limit =
            tx_inflight_limit(ring_size, batch_len, self.config.tx_inflight_limit);
        let mut tx_guard = self.tx_queue.lock();
        // Exact occupancy avoids both admitting a large backlog and retrying
        // against an unnecessarily stale consumer cache line.
        let mut free_slots = tx_guard.nb_free_exact() as usize;
        #[cfg(feature = "profiling")]
        self.profile
            .record_free_slots(free_slots, true, inflight_limit);

        let mut available =
            tx_admission_slots(ring_size, free_slots, submitted, completed, inflight_limit);
        // A configured cap can be smaller than the burst. Submit its first
        // portion immediately when the window is empty; polling first in that
        // case adds a syscall without creating any room. The backlog probe uses
        // the snapshot and short-circuits: on the steady-state batch (available
        // >= len) it is never evaluated.
        if available < batch_len && (submitted > completed || free_slots < ring_size) {
            drop(tx_guard);
            let serviced_free_slots =
                match self.service_queued_napi_tx(TxServicePhase::BeforeSubmit, Some(free_slots)) {
                    Ok(free_slots) => free_slots,
                    Err(error) => {
                        #[cfg(feature = "profiling")]
                        self.profile
                            .record_submission(tx_start_cycles, batch_len, 0);
                        return Err(error.into());
                    }
                };
            tx_guard = self.tx_queue.lock();
            // The service loop already read the TX consumer after its final
            // pass and may have advanced total_consumed via CQ drain, so reload.
            free_slots = serviced_free_slots.unwrap_or_else(|| tx_guard.nb_free_exact() as usize);
            available = tx_admission_slots(
                ring_size,
                free_slots,
                self.total_sent_packets,
                self.total_consumed,
                inflight_limit,
            );
        }
        #[cfg(feature = "profiling")]
        if available < batch_len {
            self.profile.record_admission_limited();
        }
        // Nothing is admissible: return before building descriptors or touching
        // the ring, avoiding even an empty produce path.
        if available == 0 {
            drop(tx_guard);
            #[cfg(feature = "profiling")]
            self.profile
                .record_submission(tx_start_cycles, batch_len, 0);
            return Ok(0);
        }

        let count_to_send = batch_len.min(available);

        // Only initialize descriptors that will be submitted, avoiding a
        // MAX_BATCH_SIZE-sized memset for small bursts.
        let mut descs = [MaybeUninit::<FrameDesc>::uninit(); MAX_BATCH_SIZE];
        let valid_to_send = self.prepare_descriptors(batch, count_to_send, &mut descs);

        if valid_to_send == 0 {
            drop(tx_guard);
            #[cfg(feature = "profiling")]
            {
                self.profile.record_descriptor_shortfall(count_to_send);
                self.profile
                    .record_submission(tx_start_cycles, batch_len, 0);
            }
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

        // NAPI busy-poll services the posted burst below instead of issuing a
        // NEED_WAKEUP, so no wakeup accounting applies on this path.
        #[cfg(feature = "profiling")]
        self.profile.record_wakeup(false, false, false);
        drop(tx_guard);
        self.total_sent_packets += sent;
        #[cfg(feature = "profiling")]
        {
            self.profile.record_inflight_high_watermark(
                self.total_sent_packets.saturating_sub(self.total_consumed),
            );
        }

        // Commit ownership before any CQ drain: completed frames can be reused
        // immediately by their owning worker. Error cleanup must never still
        // see those submitted PDUs in this batch.
        let mut result = finish_tx_submission(batch, sent, Ok(()));
        if result.is_ok() && sent > 0 {
            // Drain-on-pressure: only run post-submit service (which peeks and
            // reaps the completion queue) when in-flight frames are near the
            // admission window. When outstanding is well below it there are no
            // completions worth reaping yet; draining just pays an empty CQ peek
            // per submit (~94% of drains return 0 at this ring depth). The next
            // BeforeSubmit or idle pass reclaims whatever completed by then.
            let outstanding = self.total_sent_packets.saturating_sub(self.total_consumed);
            if admission_needs_drain(
                outstanding,
                ring_size,
                batch_len,
                self.config.tx_inflight_limit,
            ) {
                result = self
                    .service_queued_napi_tx(TxServicePhase::AfterSubmit, None)
                    .map(|_| sent)
                    .map_err(Into::into);
            }
        }
        #[cfg(feature = "profiling")]
        {
            self.profile.record_produce_short_batch(sent < valid_to_send);
            self.profile
                .record_descriptor_shortfall(count_to_send.saturating_sub(valid_to_send));
            self.profile
                .record_submission(tx_start_cycles, batch_len, sent);
        }

        result
    }

    /// Userspace TX ring path (no busy-poll service loop). The kernel advances
    /// the consumer only after a NEED_WAKEUP wakeup, so an empty ring is retried
    /// with nb_free rather than polled.
    fn transmit_batch_userspace(
        &mut self,
        batch: &mut Batch,
    ) -> anyhow::Result<usize> {
        // Snapshot the originally requested length once at entry; the batch is
        // drained/cleared on submit, so admission and profiling below must use
        // this original value rather than re-reading a mutated batch.
        let batch_len = batch.len();
        #[cfg(feature = "profiling")]
        let tx_start_cycles = read_tsc();
        #[cfg(not(feature = "profiling"))]
        let _tx_start_cycles: u64 = 0;
        let mut tx_guard = self.tx_queue.lock();
        // nb_free uses the cached consumer count; ordinary userspace rings rely
        // on NEED_WAKEUP wakeups to drain, so a stale read costs one syscall.
        #[cfg(feature = "profiling")]
        let inflight_limit =
            tx_inflight_limit(self.config.tx_queue_size as usize, batch_len,
                self.config.tx_inflight_limit);
        let mut free_slots = tx_guard.nb_free(batch_len as u32) as usize;
        #[cfg(feature = "profiling")]
        self.profile
            .record_free_slots(free_slots, false, inflight_limit);

        if free_slots == 0 {
            let wakeup_result = tx_guard.wakeup();
            #[cfg(feature = "profiling")]
            self.profile.record_wakeup(false, true, wakeup_result.is_err());
            if let Err(error) = wakeup_result {
                drop(tx_guard);
                #[cfg(feature = "profiling")]
                self.profile
                    .record_submission(tx_start_cycles, batch_len, 0);
                return Err(error.into());
            }
            free_slots = tx_guard.nb_free(batch_len as u32) as usize;
        }

        let count_to_send = batch_len.min(free_slots);

        // Only initialize descriptors that will be submitted, avoiding a
        // MAX_BATCH_SIZE-sized memset for small bursts.
        let mut descs = [MaybeUninit::<FrameDesc>::uninit(); MAX_BATCH_SIZE];
        let valid_to_send = self.prepare_descriptors(batch, count_to_send, &mut descs);

        if valid_to_send == 0 {
            drop(tx_guard);
            #[cfg(feature = "profiling")]
            {
                self.profile.record_descriptor_shortfall(count_to_send);
                self.profile
                    .record_submission(tx_start_cycles, batch_len, 0);
            }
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

        // Userspace rings still need the ordinary NEED_WAKEUP notification after
        // a posted burst so the kernel drains the TX ring.
        let should_wakeup = tx_guard.needs_wakeup();
        let wakeup_result = if should_wakeup {
            tx_guard.wakeup()
        } else {
            Ok(())
        };
        #[cfg(feature = "profiling")]
        self.profile
            .record_wakeup(true, should_wakeup, wakeup_result.is_err());
        drop(tx_guard);
        self.total_sent_packets += sent;

        // Commit ownership before any CQ drain: completed frames can be reused
        // immediately by their owning worker. Error cleanup must never still
        // see those submitted PDUs in this batch.
        let result = finish_tx_submission(batch, sent, wakeup_result);
        #[cfg(feature = "profiling")]
        {
            self.profile.record_produce_short_batch(sent < valid_to_send);
            self.profile
                .record_descriptor_shortfall(count_to_send.saturating_sub(valid_to_send));
            self.profile
                .record_submission(tx_start_cycles, batch_len, sent);
        }

        result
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
    /// Translate foreign UMEM packets into this socket's UMEM for TX.
    /// Returns false when this packet cannot be translated, so the caller
    /// preserves it and the remainder of the batch for a later attempt.
    #[cold]
    #[inline(never)]
    fn translate_or_copy_foreign_pdu(
        &self,
        pdu: &mut Pdu,
        registry_ptr: *mut FrameRegistry,
    ) -> bool {
        let my_umem_id = self.config.umem_config.group_id;
        if registry_ptr.is_null() {
            return false;
        }

        let headroom = pdu.w.headroom();
        let len = pdu.w.data_len();
        // UMEM groups may use different frame sizes. Preserve the unsent
        // suffix if this packet cannot fit the destination.
        if headroom > self.config.umem_config.frame_size as usize
            || len as usize > self.config.umem_config.frame_size as usize - headroom
        {
            log::warn!("TX packet does not fit destination UMEM {}", my_umem_id);
            return false;
        }

        // Allocate just a frame token: allocate_pdus_into creates a
        // MAX_BATCH_SIZE temporary even for a single foreign packet.
        // Constructing its PDU here avoids that per-packet stack work.
        let mut tokens = [FrameToken::new(0, 0)];
        // SAFETY: TLS points to this worker's live registry. End the mutable
        // borrow before dropping the old PDU, whose destructor can access the
        // same registry to release its original frame.
        let (allocated, owner) = unsafe {
            let registry = &mut *registry_ptr;
            (
                registry.allocate_batch_into(my_umem_id, &mut tokens),
                registry.worker_id,
            )
        };
        if allocated == 0 {
            return false;
        }

        let my_umem_addr = self.umem.as_ptr() as usize;
        let frame_size_log2 = self.config.umem_config.frame_size_log2;
        let frame_addr = (u64::from(tokens[0].frame_index()) << frame_size_log2) + headroom as u64;
        let new_pdu = Pdu::new(
            FrameDesc::new(frame_addr).with_length(len),
            tokens[0].umem_id(),
            owner as u8,
            Arc::as_ptr(&self.bus),
            frame_size_log2,
        );

        // SAFETY: The source PDU owns a live packet in its mapped UMEM; the
        // destination is a newly allocated frame in a different UMEM. The fit
        // check bounds the destination write, and the distinct mappings
        // guarantee non-overlapping byte ranges.
        unsafe {
            std::ptr::copy_nonoverlapping(
                pdu.w.data_ptr(pdu.umem_addr()),
                new_pdu.w.data_ptr(my_umem_addr),
                len as usize,
            );
        }
        // Normal PDU drop returns the foreign frame to its owner.
        *pdu = new_pdu;
        true
    }

    /// Build the initialized prefix of TX descriptors, translating foreign
    /// UMEM packets as needed. Stops at the first packet that cannot translate
    /// so the original batch order and unsent suffix stay intact.
    fn prepare_descriptors(
        &self,
        batch: &mut Batch,
        count_to_send: usize,
        descs: &mut [MaybeUninit<FrameDesc>; MAX_BATCH_SIZE],
    ) -> usize {
        let mut valid_to_send = 0;
        let my_umem_id = self.config.umem_config.group_id;
        let registry_ptr = get_worker_frame_registry();
        // Slice iteration avoids Option handling and per-PDU indexing checks.
        // Group IDs identify the UMEM directly, avoiding a SystemBus pointer
        // chase on the common path where packets already belong to this UMEM.
        for pdu in batch.iter_mut().take(count_to_send) {
            if pdu.umem_group_id() as usize != my_umem_id
                && !self.translate_or_copy_foreign_pdu(pdu, registry_ptr)
            {
                break;
            }
            descs[valid_to_send].write(pdu.to_frame_desc());
            valid_to_send += 1;
        }
        valid_to_send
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
    /// BeforeSubmit passes the free-slot count already read by transmit_batch.
    /// Returns the most recent exact count for subsequent admission.
    fn service_queued_napi_tx(
        &mut self,
        phase: TxServicePhase,
        initial_free_slots: Option<usize>,
    ) -> std::io::Result<Option<usize>> {
        let ring_size = self.config.tx_queue_size as usize;
        let mut last_free_slots = None;
        for pass in 0..MAX_TX_SERVICE_PASSES {
            let mut tx = self.tx_queue.lock();
            let free_before = if pass == 0 {
                initial_free_slots.unwrap_or_else(|| tx.nb_free_exact() as usize)
            } else {
                tx.nb_free_exact() as usize
            };
            last_free_slots = Some(free_before);
            if free_before == ring_size && self.total_consumed >= self.total_sent_packets {
                break;
            }
            let completed_before = self.total_consumed;
            // Record the poll pass before propagating any error, then bail out.
            if let Err(error) = &self.service_napi_tx(&mut tx) {
                #[cfg(feature = "profiling")]
                self.profile.record_poll_pass(
                    phase,
                    free_before,
                    self.config.tx_service == TxService::Sendto,
                    None,
                );
                return Err(std::io::Error::new(error.kind(), error.to_string()));
            }
            drop(tx);
            self.drain_completion_queue();
            let completion_progress = self.total_consumed > completed_before;
            // A CQ completion already proves progress. Read the TX consumer
            // only when ring movement must be checked, when profiling needs
            // the histogram bucket, or for BeforeSubmit's final admission.
            let need_free_after = cfg!(feature = "profiling")
                || !completion_progress
                || (matches!(phase, TxServicePhase::BeforeSubmit)
                    && pass + 1 == MAX_TX_SERVICE_PASSES);
            let free_after = need_free_after.then(|| self.tx_queue.lock().nb_free_exact() as usize);
            last_free_slots = free_after;
            let freed_slots = free_after.map_or(0, |free| free.saturating_sub(free_before));
            let progress = completion_progress || freed_slots > 0;
            #[cfg(feature = "profiling")]
            self.profile.record_poll_pass(
                phase,
                free_before,
                self.config.tx_service == TxService::Sendto,
                Some(PollPassProgress {
                    free_after: free_after.expect("profiling always reads post-service free slots"),
                    freed_slots,
                    made_progress: progress,
                }),
            );
            if !progress {
                break;
            }
        }
        Ok(last_free_slots)
    }

    /// The caller already drained the CQ. Service any descriptors left in the
    /// TX ring, even if the generator no longer routes batches to this sink.
    fn service_idle_tx(&mut self) -> anyhow::Result<()> {
        #[cfg(feature = "profiling")]
        self.profile.record_idle_call();
        if self.config.poll_mode == "napi_busy_poll" {
            return self
                .service_queued_napi_tx(TxServicePhase::Idle, None)
                .map(|_| ())
                .map_err(Into::into);
        }
        let mut tx = self.tx_queue.lock();
        // Read the consumer only on this infrequent maintenance path. A stale
        // cached count could cause needless syscalls after the queue is empty.
        if tx.nb_free_exact() == self.config.tx_queue_size {
            return Ok(());
        }
        if tx.needs_wakeup() {
            let result = tx.wakeup();
            drop(tx);
            #[cfg(feature = "profiling")]
            self.profile.record_wakeup(false, true, result.is_err());
            result?;
            self.drain_completion_queue();
        }
        Ok(())
    }

    /// Consumes frames that the NIC has finished transmitting.
    fn drain_completion_queue(&mut self) -> usize {
        #[cfg(feature = "profiling")]
        self.profile.record_completion_drain_start();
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
                self.profile.record_completion_drain_result(0);
                self.profile
                    .record_completion_drain_cycles(read_tsc().saturating_sub(cq_start_cycles));
            }
            return 0;
        }
        self.total_consumed += consumed;
        #[cfg(feature = "profiling")]
        self.profile.record_completion_drain_result(consumed);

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

        for completion_idx in 0..consumed {
            let addr = self.comp_descs_helper[completion_idx];
            // Shift the 64-bit byte offset before narrowing; UMEM mappings can
            // exceed 4 GiB even though their frame indices still fit in u32.
            let local_idx = (addr >> frame_size_log2) as u32;
            let Some(frame) = self.bus.resolve_local_frame_idx(umem_id, local_idx) else {
                #[cfg(feature = "profiling")]
                self.profile.record_unresolved_completion();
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
            self.queue_foreign_completion(frame.worker_id, frame.frame_token);
        }
        self.flush_foreign_completions();
        #[cfg(feature = "profiling")]
        self.profile
            .record_completion_drain_cycles(read_tsc().saturating_sub(cq_start_cycles));
        consumed
    }

    #[inline]
    fn queue_foreign_completion(&mut self, worker_id: usize, token: FrameToken) {
        if self.completion_return_batches[worker_id].is_full() {
            self.flush_foreign_completions_for(worker_id);
        }
        let inserted = self.completion_return_batches[worker_id].push(token);
        debug_assert!(inserted, "completion batch must accept a token");
        if self.completion_return_batches[worker_id].is_full() {
            // The queue operation is amortized across a compact group of tokens.
            self.flush_foreign_completions_for(worker_id);
        }
    }

    #[inline]
    fn flush_foreign_completions(&mut self) {
        for worker_id in 0..self.completion_return_batches.len() {
            self.flush_foreign_completions_for(worker_id);
        }
    }

    fn flush_foreign_completions_for(&mut self, worker_id: usize) {
        if self.completion_return_batches[worker_id].is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.completion_return_batches[worker_id]);
        let queue = &self.bus.bus_senders[worker_id];
        let batch = match queue.push(FrameReturnItem::Batch(batch)) {
            Ok(()) => return,
            Err(FrameReturnItem::Batch(batch)) => batch,
            Err(FrameReturnItem::Single(_)) => unreachable!("pushed a batch queue item"),
        };
        // A consumer may free slots immediately after the batch push fails.
        // Fall back to the original per-token return behavior before reporting leaks.
        for token_idx in 0..batch.len() {
            let token = batch.token_at(token_idx);
            if queue.push(FrameReturnItem::Single(token)).is_err() {
                #[cfg(feature = "profiling")]
                self.profile.record_return_queue_full();
                log::error!("CRITICAL: return queue full, frame token {} leaked!", token);
            }
        }
    }
}
impl Drop for XSocketTx {
    fn drop(&mut self) {
        // NOTE: This socket performs no teardown work here. Owned frames were
        // already returned to their owners through the SystemBus as TX completions,
        // and this TX half does not own shared resources on its own. The entirety of
        // `Drop` below is therefore debug/diagnostics reporting only — it exists solely
        // to summarize what happened on this queue after it has gone quiet.
        self.log_drop_debug_report();
    }
}

impl XSocketTx {
    /// Emits the drop-time diagnostics for a retired TX socket.
    ///
    /// Everything in here is used purely for debugging and profiling; none of it
    /// affects packet ownership, memory lifetime, or any functional teardown. It can
    /// be compiled out wholesale by disabling the `profiling` feature (the detailed
    /// report) or dropping log verbosity below INFO/DEBUG.
    fn log_drop_debug_report(&mut self) {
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
                r#"TX profile: {interface} queue {queue}
  TX submission
    Calls                                {calls:>20}
    Non-empty/Empty batches              {non_empty_calls:>20} / Empty {empty_calls}
    Packets offered                      {offered:>20}
    Packets submitted                    {submitted:>20}
    Packets unsubmitted                  {unsubmitted:>20}
    Partial batches                      {partial:>20}
    Zero submission batches              {zero_submissions:>20}
    Descriptor shortfalls                {descriptor_shortfalls:>20}
    Produce short batches                {produce_short:>20}
    TX submit cycles                     {submit_cycles:>20}
    Cycles per input packet              {cycles_per_input:>20}
    Cycles per submitted packet          {cycles_per_submitted:>20}

  TX ring free slots histogram          Before service    After NAPI service
      0                                   {free_before_0:>20}    {free_after_0:>20}
      1-127                               {free_before_1:>20}    {free_after_1:>20}
      128-255                             {free_before_2:>20}    {free_after_2:>20}
      256-511                             {free_before_3:>20}    {free_after_3:>20}
      512-1023                            {free_before_4:>20}    {free_after_4:>20}
      >=1024                              {free_before_5:>20}    {free_after_5:>20}

  NAPI service (mode: {tx_service})
    Calls                                {service_calls:>20}
    Early calls                          {early_calls:>20}
    Post-submit services                 {post_submit:>20}
    Progress calls                       {progress:>20}
    No-progress calls                    {no_progress:>20}
    Freed slots                          {freed_slots:>20}
    Errors                               {service_errors:>20}

  TX in-flight window
    Limit maximum                       {limit_max:>20}
    In-flight high watermark             {inflight_max:>20}
    Admission-limited calls              {limited_calls:>20}

  Idle service
    Calls                                {idle_calls:>20}
    NAPI services                        {idle_services:>20}

  Wakeup
    Checks                               {wakeup_checks:>20}
    Calls                                {wakeup_calls:>20}
    Errors                               {wakeup_errors:>20}

  Completion queue
    Drain calls                          {cq_calls:>20}
    Empty calls                          {cq_empty:>20}
    Completed frames                     {cq_completed:>20}
    Maximum completion batch             {cq_max_batch:>20}
    Unresolved frames                    {cq_unresolved:>20}
    Return queue full                    {cq_return_full:>20}
    Drain cycles                         {cq_cycles:>20}
    Cycles per completion                {cycles_per_completion:>20}"#,
                interface = self.config.interface,
                queue = self.config.queue_id,
                calls = self.profile.calls,
                empty_calls = self.profile.empty_calls,
                non_empty_calls = self.profile.calls - self.profile.empty_calls,
                offered = self.profile.input_packets,
                submitted = self.profile.submitted_packets,
                unsubmitted = self.profile.unsubmitted_packets,
                partial = self.profile.partial_batches,
                zero_submissions = self.profile.zero_submission_batches,
                descriptor_shortfalls = self.profile.descriptor_shortfalls,
                produce_short = self.profile.produce_short_batches,
                submit_cycles = self.profile.tx_submit_cycles,
                cycles_per_input = tx_cycles_per_input,
                cycles_per_submitted = tx_cycles_per_submitted,
                free_before_0 = self.profile.free_slots_histogram[0],
                free_before_1 = self.profile.free_slots_histogram[1],
                free_before_2 = self.profile.free_slots_histogram[2],
                free_before_3 = self.profile.free_slots_histogram[3],
                free_before_4 = self.profile.free_slots_histogram[4],
                free_before_5 = self.profile.free_slots_histogram[5],
                free_after_0 = self.profile.post_poll_free_slots_histogram[0],
                free_after_1 = self.profile.post_poll_free_slots_histogram[1],
                free_after_2 = self.profile.post_poll_free_slots_histogram[2],
                free_after_3 = self.profile.post_poll_free_slots_histogram[3],
                free_after_4 = self.profile.post_poll_free_slots_histogram[4],
                free_after_5 = self.profile.post_poll_free_slots_histogram[5],
                tx_service = self.config.tx_service,
                service_calls = self.profile.busy_poll_calls,
                early_calls = self.profile.early_poll_calls,
                post_submit = self.profile.post_submit_services,
                progress = self.profile.busy_poll_progress,
                no_progress = self.profile.busy_poll_no_progress,
                freed_slots = self.profile.busy_poll_freed_slots,
                service_errors = self.profile.busy_poll_errors,
                limit_max = self.profile.inflight_limit_max,
                inflight_max = self.profile.inflight_high_watermark,
                limited_calls = self.profile.admission_limited_calls,
                idle_calls = self.profile.idle_calls,
                idle_services = self.profile.idle_poll_calls,
                wakeup_checks = self.profile.wakeup_checks,
                wakeup_calls = self.profile.wakeup_calls,
                wakeup_errors = self.profile.wakeup_errors,
                cq_calls = self.profile.cq_drain_calls,
                cq_empty = self.profile.cq_empty_calls,
                cq_completed = self.profile.cq_completed_frames,
                cq_max_batch = self.profile.cq_max_batch,
                cq_unresolved = self.profile.cq_unresolved_frames,
                cq_return_full = self.profile.cq_return_queue_full,
                cq_cycles = self.profile.cq_drain_cycles,
                cycles_per_completion = cq_cycles_per_completion,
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
            assert_eq!(
                bus.bus_senders[0].pop(),
                Some(FrameReturnItem::Single(FrameToken::new(0, 2)))
            );
            assert_eq!(
                bus.bus_senders[0].pop(),
                Some(FrameReturnItem::Single(FrameToken::new(0, 3)))
            );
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
            assert_eq!(
                bus.bus_senders[0].pop(),
                Some(FrameReturnItem::Single(FrameToken::new(0, 2)))
            );
            assert_eq!(
                bus.bus_senders[0].pop(),
                Some(FrameReturnItem::Single(FrameToken::new(0, 3)))
            );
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
                assert_eq!(
                    bus.bus_senders[0].pop(),
                    Some(FrameReturnItem::Single(FrameToken::new(0, i)))
                );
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
