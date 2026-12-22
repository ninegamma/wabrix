use crate::config::hot_config::{HotPipelineConfig, NodeDynamicState};
use arc_swap::ArcSwap;
use crossbeam_utils::CachePadded;
use log::{info, warn};
use macaddr::MacAddr6;
use network_types::eth::{EthHdr, EtherType};
use network_types::ip::{IpProto, Ipv4Hdr};
use network_types::tcp::TcpHdr;
use rand::prelude::SmallRng;
use rand::TryRng;
use serde::{Deserialize, Serialize};
use std::arch::x86_64::_rdtsc;
use std::mem::MaybeUninit;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use wabrix_api::headers::HeaderPtr;
use wabrix_base::frame_registry::get_worker_frame_registry;
use wabrix_base::interface::batch::Batch;
use wabrix_base::interface::Pdu;
use wabrix_base::{Directive, Node, NodeId};
// WASM Imports
use wabrix_api::MAX_BATCH_SIZE;
use wabrix_base::system::PlatformData;
#[cfg(feature = "wasm")]
use wabrix_wasm::wasm_manager::{MyHostState, WasmManager};
#[cfg(feature = "wasm")]
use wasmtime::component::{bindgen, ResourceTable};
#[cfg(feature = "wasm")]
use wasmtime::Store;
#[cfg(feature = "wasm")]
use wasmtime_wasi::WasiCtxBuilder;

#[cfg(feature = "wasm")]
bindgen!({
    path: "../../wabrix_api/wit/wabrix.wit",
    world: "generator-plugin", // Tells bindgen to generate the generator code
});

/// Computes the minimum number of TSC cycles between generator batches.
///
/// `pps_limit == 0` is rejected at every configuration ingress. If a zero value
/// still reaches the hot path, return `u64::MAX` so the generator stalls instead
/// of panicking on division by zero.
#[inline]
pub(crate) fn compute_min_interbatch_gap(
    tsc_frequency: u64,
    pps_limit: u64,
    batch_size: u32,
) -> u64 {
    const PATCH_CYCLES: u64 = 2000;
    match tsc_frequency.checked_div(pps_limit) {
        Some(cycles_per_packet) => cycles_per_packet
            .saturating_mul(batch_size as u64)
            .saturating_sub(PATCH_CYCLES),
        None => u64::MAX,
    }
}

/// A packet generator node that creates packets
/// This is a source node that generates synthetic traffic.
pub struct GeneratorNode {
    id: NodeId,
    next_node: NodeId,
    /// The UMEM group ID to allocate frames from
    umem_group_id: usize,
    /// Worker ID for this generator instance
    worker_id: usize,
    /// Number of packets to generate per batch
    batch_size: u32,
    /// Last pps_limit observed from the hot config. Tracked so the interbatch
    /// gap is recomputed only when pps_limit or batch_size actually changes,
    /// avoiding a division on every batch (including idle spins).
    pps_limit: u64,
    /// minimum interbatch gap in tsc cycles
    min_interbatch_gap: u64,
    lastbatch_timestamp: u64,
    start_delay: u64,
    start_time: u64,
    packets_to_generate: u64,
    /// Total packets generated per worker
    total_generated: u64,
    /// Flag indicating if generation is complete
    finished: bool,
    /// Timestamp of first packet burst (TSC cycles)
    first_burst_timestamp: u64,
    /// Timestamp of last packet burst (TSC cycles)
    last_burst_timestamp: u64,
    /// Instant of first packet burst (std::time)
    first_burst_instant: Option<std::time::Instant>,
    /// Instant of last packet burst (std::time)
    last_burst_instant: Option<std::time::Instant>,
    rng: SmallRng,
    /// Source MAC address (from interface)
    src_mac: MacAddr6,
    /// Destination IP address
    dst_ip: Ipv4Addr,
    /// Destination MAC address
    dst_mac: MacAddr6,
    next_log_threshold: u64,
    scratch_pdus: [core::mem::MaybeUninit<Pdu>; MAX_BATCH_SIZE],
    #[cfg(feature = "profiling")]
    total_cycles: u64,
    // new fields for GUI controlled generator
    state: GenState,
    packets_generated_this_run: u64,
    /// Pipeline RCU handle resolved once at construction. Keeping it here avoids
    /// a HashMap<String, _> lookup (SipHash on a heap String) on every process call.
    hot_pipeline_config: Arc<ArcSwap<HotPipelineConfig>>,
    /// Position in `HotPipelineConfig::fast_nodes`, fixed for this node instance.
    /// Storing it avoids the name_to_index HashMap lookup on the hot path.
    fast_node_index: usize,
    // telemetry atomics shared with TelemetryRegistry
    tm_total: Arc<CachePadded<AtomicU64>>,
    tm_this_run: Arc<CachePadded<AtomicU64>>,
    // Exposed to the telemetry registry as the "total_cycles" counter and
    // consumed by external metrics/GUI readers. Not written under --no-profiling,
    // so silence dead-code there while keeping the shared-interface field.
    #[cfg_attr(not(feature = "profiling"), allow(dead_code))]
    tm_avg_cycles: Arc<CachePadded<AtomicU64>>,
    tm_pps: Arc<CachePadded<AtomicU64>>,
    tm_is_running: Arc<AtomicBool>,

    // === WASM FIELDS ===
    #[cfg(feature = "wasm")]
    store: Option<Store<MyHostState>>,
    #[cfg(feature = "wasm")]
    bindings: Option<GeneratorPlugin>,
    #[cfg(feature = "wasm")]
    umem_offset: u32,
    platform_data: PlatformData,
}

#[derive(PartialEq, Debug, Clone, Serialize, Deserialize)]
pub enum GenState {
    Idle,
    Generating,
    Finished,
}

impl GeneratorNode {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: NodeId,
        next_node: NodeId,
        umem_group_id: usize,
        worker_id: usize,
        batch_size: u32,
        pps_limit: u64,
        min_interbatch_gap: u64,  // minimum interbatch_gap in tsc cycles
        packets_to_generate: u64, // 0: no limit
        src_mac: MacAddr6,
        dst_ip: Ipv4Addr,
        dst_mac: MacAddr6,
        hot_pipeline_config: Arc<ArcSwap<HotPipelineConfig>>,
        fast_node_index: usize,
        autostart: bool,
        tm_total: Arc<CachePadded<AtomicU64>>,
        tm_this_run: Arc<CachePadded<AtomicU64>>,
        tm_avg_cycles: Arc<CachePadded<AtomicU64>>,
        tm_pps: Arc<CachePadded<AtomicU64>>,
        tm_is_running: Arc<AtomicBool>,
        #[cfg(feature = "wasm")] wasm_manager: Option<&WasmManager>,
        #[cfg(feature = "wasm")] wasm_file_path: Option<&str>,
        #[cfg(feature = "wasm")] node_data: std::collections::HashMap<String, String>,
        platform_data: PlatformData,
    ) -> Self {
        #[cfg(feature = "wasm")]
        let mut wasm_umem_offset = 0;

        #[cfg(feature = "wasm")]
        let (store, bindings) = if let (Some(manager), Some(path)) = (wasm_manager, wasm_file_path)
        {
            let component = manager
                .get_component(path)
                .expect("Failed to load Gen Wasm");
            let partition_handle = manager.make_partition_handle();
            wasm_umem_offset = partition_handle.wasm_umem_offset();
            manager.set_instantiation_handle(partition_handle.clone());

            let wasi_ctx = WasiCtxBuilder::new()
                .inherit_stdout()
                .inherit_stderr()
                .build();
            let mut store = Store::new(
                manager.engine(),
                MyHostState::new(
                    wasi_ctx,
                    ResourceTable::new(),
                    partition_handle.clone(),
                    // Deprecated generator world has no engine-control import; supply an inert flag.
                    Arc::default(),
                ),
            );

            let bindings = GeneratorPlugin::instantiate(&mut store, &component, manager.linker())
                .expect("Failed to instantiate Generator Wasm");

            let data: Vec<(String, String)> = node_data.into_iter().collect();
            bindings
                .wabrix_plugins_generator()
                .call_init_data(&mut store, &data, worker_id as u32)
                .expect("Failed to call init-data on WASM generator");

            (Some(store), Some(bindings))
        } else {
            (None, None)
        };

        Self {
            id,
            next_node,
            umem_group_id,
            worker_id,
            min_interbatch_gap,
            lastbatch_timestamp: 0,
            start_delay: 0,
            start_time: 0,
            batch_size,
            pps_limit,
            packets_to_generate,
            total_generated: 0,
            finished: false,
            first_burst_timestamp: 0,
            last_burst_timestamp: 0,
            first_burst_instant: None,
            last_burst_instant: None,
            rng: rand::make_rng(),
            src_mac,
            dst_mac,
            dst_ip,
            next_log_threshold: 0,
            scratch_pdus: unsafe { MaybeUninit::uninit().assume_init() },
            #[cfg(feature = "profiling")]
            total_cycles: 0,
            state: if autostart {
                GenState::Generating
            } else {
                GenState::Idle
            },
            packets_generated_this_run: 0,
            hot_pipeline_config,
            fast_node_index,
            tm_total,
            tm_this_run,
            tm_avg_cycles,
            tm_pps,
            tm_is_running,
            #[cfg(feature = "wasm")]
            store,
            #[cfg(feature = "wasm")]
            bindings,
            #[cfg(feature = "wasm")]
            umem_offset: wasm_umem_offset,
            platform_data,
        }
    }

    /// Initializes PDU by writing headers directly into the frame at the current data pointer,
    /// without consuming headroom. This leaves headroom available for future header additions.
    fn initialize_pdu(&mut self, pdu: &mut Pdu, seqn: u32, dst_port: u16) -> anyhow::Result<()> {
        // Create headers
        let mac = EthHdr::new(
            self.dst_mac.into_array(),
            self.src_mac.into_array(),
            EtherType::Ipv4,
        );

        let mut ip = Ipv4Hdr {
            vihl: 0,
            tos: 0,
            tot_len: [0; 2],
            id: [0; 2],
            frags: [0; 2],
            ttl: 0,
            proto: 0,
            check: [0; 2],
            src_addr: [0; 4],
            dst_addr: [0; 4],
        };
        ip.set_src_addr(Ipv4Addr::from(self.rng.try_next_u32()?));
        ip.set_dst_addr(self.dst_ip);
        ip.ttl = 128;
        ip.set_vihl(4, Ipv4Hdr::LEN as u8);
        ip.set_proto(IpProto::Tcp);
        ip.set_tot_len((Ipv4Hdr::LEN + TcpHdr::LEN) as u16);
        ip.set_frags(0x2, 0); // DF=1, MF=0: don't fragment

        let mut tcp = TcpHdr {
            source: [0; 2],
            dest: [0; 2],
            seq: [0; 4],
            ack_seq: [0; 4],
            _bitfield_align_1: [],
            _bitfield_1: TcpHdr::new_bitfield_1(0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            window: [0; 2],
            check: [0; 2],
            urg_ptr: [0; 2],
        };
        tcp.set_syn(1);
        tcp.source = 111u16.to_be_bytes();
        tcp.dest = dst_port.to_be_bytes();
        tcp.set_doff(5);
        tcp.seq = seqn.to_be_bytes();

        // Calculate total packet size
        let mac_size = EthHdr::LEN;
        let ip_size = Ipv4Hdr::LEN;
        let tcp_size = TcpHdr::LEN;
        let total_size = mac_size + ip_size + tcp_size;

        let umem_addr = pdu.umem_addr();
        let frame_base_addr = pdu.base_addr();
        // Write headers directly into the frame at current data pointer
        let data_ptr = pdu.data_ptr(umem_addr);

        // SAFETY: `pdu` owns a live UMEM frame large enough for these fixed-size
        // Ethernet, IPv4, and TCP headers. Each destination is within `total_size`,
        // and the HeaderStack offsets are calculated relative to this frame's base.
        unsafe {
            // Write MAC header
            let mac_ptr = data_ptr as *mut EthHdr;
            std::ptr::copy_nonoverlapping(&mac as *const EthHdr, mac_ptr, 1);

            // Write IP header
            let ip_ptr = data_ptr.add(mac_size) as *mut Ipv4Hdr;
            std::ptr::copy_nonoverlapping(&ip as *const Ipv4Hdr, ip_ptr, 1);

            // Write TCP header
            let tcp_ptr = data_ptr.add(mac_size + ip_size) as *mut TcpHdr;
            std::ptr::copy_nonoverlapping(&tcp as *const TcpHdr, tcp_ptr, 1);

            // Initialize HeaderStack with the correct offsets
            pdu.headers_mut()
                .push(frame_base_addr, HeaderPtr::Eth(mac_ptr));
            pdu.headers_mut()
                .push(frame_base_addr, HeaderPtr::Ip(ip_ptr));
            pdu.headers_mut()
                .push(frame_base_addr, HeaderPtr::Tcp(tcp_ptr));
        }

        // Update PDU data length
        pdu.w.set_data_length(total_size as u32);
        // log::trace!("Initialized PDU with seqn {}, dst_port {}: {}", seqn, dst_port, pdu);
        Ok(())
    }

    /// Latch into Finished state when the run completes.
    /// Each worker does this independently — no shared RCU write, so other workers
    /// are not affected. The frontend detects completion via tm_is_running going false
    /// and sends a GUI stop, which then resets the hot-config to Idle for all workers.
    fn reset_to_idle(&mut self) {
        self.state = GenState::Finished;
        self.finished = true;
        self.tm_is_running.store(false, Ordering::Relaxed);
    }

    pub fn get_stats(&self) -> u64 {
        self.total_generated
    }

    /// Check if the generator has finished generating all required packets
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Get the duration of actual packet burst generation in TSC cycles
    pub fn get_burst_duration_cycles(&self) -> u64 {
        self.last_burst_timestamp
            .saturating_sub(self.first_burst_timestamp)
    }

    /// Get the duration of actual packet burst generation using std::time
    pub fn get_burst_duration(&self) -> Option<std::time::Duration> {
        if let (Some(first), Some(last)) = (self.first_burst_instant, self.last_burst_instant) {
            Some(last.duration_since(first))
        } else {
            None
        }
    }
}

impl Node for GeneratorNode {
    fn id(&self) -> &NodeId {
        &self.id
    }

    fn process(&mut self, batch: &mut Batch) -> Directive {
        #[cfg(feature = "profiling")]
        let start_cycles = unsafe { _rdtsc() };

        // =========================================================
        // 1. DYNAMIC HOT-CONFIG (GUI CONTROL)
        // =========================================================
        let mut b_dst_changed = false;
        // The pipeline RCU handle and fast_nodes index are resolved once at
        // construction, so the hot path skips both HashMap lookups (SipHash over
        // heap Strings) on every batch, including idle spins.
        let hot_config = self.hot_pipeline_config.load();
        if let Some(node_data) = hot_config.fast_nodes.get(self.fast_node_index) {
            let dynamic_state = &node_data.dynamic_state;
            // Match cleanly on our specific node state
            if let NodeDynamicState::Generator {
                state,
                pps_limit,
                packet_limit,
                batch_size,
                dst_ip,
                dst_mac,
            } = dynamic_state
            {
                let batch_size_changed = self.batch_size != *batch_size;
                if batch_size_changed {
                    self.batch_size = *batch_size;
                }
                b_dst_changed = self.dst_ip != *dst_ip || self.dst_mac != *dst_mac;
                if b_dst_changed {
                    self.dst_ip = *dst_ip;
                    self.dst_mac = *dst_mac;
                }
                // Instantly apply hot updates!
                if self.state != *state {
                    log::info!(
                        "Generator {} state changed to {:?}, pps_limit: {}, packet_limit: {}",
                        self.id,
                        state,
                        pps_limit,
                        packet_limit
                    );
                    if *state == GenState::Generating && self.state == GenState::Idle {
                        self.packets_generated_this_run = 0;
                        self.tm_this_run.store(0, Ordering::Relaxed);
                        self.tm_pps.store(0, Ordering::Relaxed);
                        self.tm_is_running.store(true, Ordering::Relaxed);
                        self.finished = false;

                        // Reset burst timers for accurate PPS on subsequent runs
                        self.first_burst_timestamp = 0;
                        self.first_burst_instant = None;
                        self.last_burst_timestamp = 0;
                        self.last_burst_instant = None;
                        self.lastbatch_timestamp = 0;

                        log::info!("PacketGenNode {}: GUI triggered START!", self.id);
                    }
                    // RESET LATCH: Any time we receive 'stop', reset back to Idle
                    else if *state == GenState::Idle && self.state != GenState::Idle {
                        log::info!(
                            "PacketGenNode {}: GUI triggered STOP! Reset to Idle.",
                            self.id
                        );
                        self.tm_is_running.store(false, Ordering::Relaxed);
                        self.finished = false;
                    }
                    self.state = state.clone();
                }

                // Recalculate the gap only when its inputs changed; otherwise keep
                // the cached value and avoid a division on every idle/active batch.
                let pps_limit_changed = self.pps_limit != *pps_limit;
                if pps_limit_changed {
                    self.pps_limit = *pps_limit;
                }
                if pps_limit_changed || batch_size_changed {
                    self.min_interbatch_gap = compute_min_interbatch_gap(
                        self.platform_data.tsc_frequency,
                        *pps_limit,
                        self.batch_size,
                    );
                }
                self.packets_to_generate = *packet_limit;
            }
        }

        // =========================================================
        // 2. STATE MACHINE CHECKS
        // =========================================================

        // If we are Idle or Finished (run complete, waiting for GUI stop), pass the empty batch forward.
        if self.state == GenState::Idle || self.state == GenState::Finished {
            batch.clear();
            return Directive::Next((&self.next_node).into());
        }

        // Failsafe for CLI mode
        if self.finished {
            batch.clear();
            return Directive::Next((&self.next_node).into());
        }

        let now = unsafe { _rdtsc() };
        if self.start_time == 0 {
            self.start_time = now;
        }

        // Check if we've reached the packet limit FOR THIS SPECIFIC RUN
        if self.packets_to_generate > 0
            && self.packets_generated_this_run >= self.packets_to_generate
        {
            self.last_burst_instant = Some(std::time::Instant::now());
            info!(
                "PacketGenerator {}: Finished generating {} packets this run. Resetting to Idle.",
                self.id, self.packets_generated_this_run
            );
            self.reset_to_idle();
            batch.clear();
            return Directive::Next((&self.next_node).into());
        }

        // Force the very first batch of a run to fire instantly
        let is_first_batch = self.packets_generated_this_run == 0;

        if !is_first_batch {
            // Only enforce interbatch timing AFTER the first batch has fired
            if !((now - self.lastbatch_timestamp) >= self.min_interbatch_gap
                && (now - self.start_time) >= self.start_delay)
            {
                batch.clear();
                return Directive::Next((&self.next_node).into());
            }
        }

        // =========================================================
        // 3. PACKET GENERATION
        // =========================================================

        batch.clear();

        let registry_ptr = get_worker_frame_registry();
        if registry_ptr.is_null() {
            warn!("PacketGenNode {}: Frame registry not available", self.id);
            return Directive::Stop;
        }
        let frame_registry = unsafe { &mut *registry_ptr };

        // Calculate how many packets we can still generate THIS RUN to not exceed the limit
        let remaining = if self.packets_to_generate > 0 {
            self.packets_to_generate
                .saturating_sub(self.packets_generated_this_run)
        } else {
            u64::MAX
        };
        let frames_to_generate = std::cmp::min(
            std::cmp::min(self.batch_size as u64, remaining),
            MAX_BATCH_SIZE as u64,
        );

        if frames_to_generate == 0 {
            self.reset_to_idle();
            batch.clear();
            return Directive::Next((&self.next_node).into());
        }

        let allocated = frame_registry.allocate_pdus_into(
            self.umem_group_id,
            &mut self.scratch_pdus[..frames_to_generate as usize],
        );

        if allocated == 0 {
            // We are temporarily out of frames (RX socket is hoarding, or TX ring is full).
            // Pass an empty batch forward to force BatchTxNode to poll the Completion Queue!
            batch.clear();
            return Directive::Next((&self.next_node).into());
        }

        let mut generated = 0;
        let start_seq_num = self.total_generated as u32;
        let dst_port = self.worker_id as u16;

        #[cfg(feature = "wasm")]
        let wasm_lengths = if let (Some(store), Some(bindings)) = (&mut self.store, &self.bindings)
        {
            if b_dst_changed {
                let [i0, i1, i2, i3] = self.dst_ip.octets();
                let [m0, m1, m2, m3, m4, m5] = self.dst_mac.into_array();
                bindings
                    .wabrix_plugins_generator()
                    .call_set_dst(
                        &mut *store, //REBORROW as we still need store later on
                        (m0, m1, m2, m3, m4, m5),
                        (i0, i1, i2, i3),
                    )
                    .unwrap_or_else(|e| {
                        log::error!("WASM Generator failed to set destination: {}", e);
                    });
            }

            let active_bytes = allocated * size_of::<Pdu>();
            let batch_bytes: &[u8] = unsafe {
                std::slice::from_raw_parts(self.scratch_pdus.as_ptr() as *const u8, active_bytes)
            };

            // Just pass the bytes and the offset. The plugin handles the rest!
            let lengths = bindings
                .wabrix_plugins_generator()
                .call_generate_batch(store, batch_bytes, self.umem_offset)
                .unwrap_or_else(|e| {
                    log::error!("WASM Generator failed: {}", e);
                    vec![0; allocated]
                });

            if lengths.len() != allocated {
                log::error!(
                    "WASM returned {} lengths for {} pdus!",
                    lengths.len(),
                    allocated
                );
                vec![0; allocated]
            } else {
                lengths
            }
        } else {
            vec![]
        };

        #[allow(clippy::needless_range_loop)]
        for i in 0..allocated {
            let mut pdu = unsafe { self.scratch_pdus[i].assume_init_read() };

            // we must update the data length of the pdu here, because the pdu cannot be changed by the plugin
            #[cfg(feature = "wasm")]
            if self.bindings.is_some() {
                let pkt_len = wasm_lengths[i];
                if pkt_len > 0 {
                    pdu.w.set_data_length(pkt_len);
                    if batch.push(pdu).is_ok() {
                        generated += 1;
                    } else {
                        break;
                    }
                }
                continue;
            }

            // Native Fallback (if the continue above is not hit)
            let seq_num = start_seq_num + generated as u32;
            if let Err(e) = self.initialize_pdu(&mut pdu, seq_num, dst_port) {
                log::warn!("Failed to create headers natively: {:?}", e);
                continue;
            }

            if batch.push(pdu).is_ok() {
                generated += 1;
            } else {
                break;
            }
        }

        self.lastbatch_timestamp = now;

        if generated > 0 {
            if self.first_burst_timestamp == 0 {
                self.first_burst_timestamp = now;
                self.first_burst_instant = Some(std::time::Instant::now());
            }
            self.last_burst_timestamp = now;

            // Increment both counters!
            self.total_generated += generated;
            self.packets_generated_this_run += generated;
            self.tm_total.store(self.total_generated, Ordering::Relaxed);
            self.tm_this_run
                .store(self.packets_generated_this_run, Ordering::Relaxed);
            if let Some(first) = self.first_burst_instant {
                let elapsed = first.elapsed().as_secs_f64();
                if elapsed > 0.001 {
                    self.tm_pps.store(
                        (self.packets_generated_this_run as f64 / elapsed) as u64,
                        Ordering::Relaxed,
                    );
                }
            }

            #[cfg(feature = "profiling")]
            {
                self.tm_avg_cycles
                    .store(self.total_cycles, Ordering::Relaxed);
            }

            const LOG_INTERVAL: u64 = 1_000_000;
            if self.total_generated >= self.next_log_threshold {
                log::trace!(
                    "PacketGenNode {}: Generated {} packets",
                    self.id,
                    self.total_generated
                );
                self.next_log_threshold += LOG_INTERVAL;
            }

            #[cfg(feature = "profiling")]
            {
                let end_cycles = unsafe { _rdtsc() };
                self.total_cycles += end_cycles - start_cycles;
            }

            Directive::Next((&self.next_node).into())
        } else {
            Directive::Stop
        }
    }

    #[inline]
    fn processed_packets(&self) -> u64 {
        self.total_generated
    }

    fn full_batch_count(&self) -> Option<u32> {
        Some(self.batch_size)
    }

    #[cfg(feature = "profiling")]
    fn profiling_cycles(&self) -> u64 {
        self.total_cycles
    }
}
