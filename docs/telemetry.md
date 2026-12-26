# Wabrix Telemetry Architecture

The data plane increments cache-padded atomic counters while processing packets;
the asynchronous control plane aggregates those counters, computes rates, and
publishes snapshots. Telemetry does not pause worker threads or allocate memory
on the packet path.

## 1. `TelemetryMetrics` — fast-path metrics

`TelemetryMetrics` is the shared record registered for a node instance. It
contains:

* `node_id`, later replaced with the fully qualified
  `<pipeline>/<node>` label by `TelemetryRegistry::register_metrics`.
* `counter_names` behind a `RwLock<Vec<String>>`, plus `counters_pkts` and
  `counters_bytes`, each a `Vec<Arc<CachePadded<AtomicU64>>>`.
* Optional `active_flag` (`Arc<AtomicBool>`) to explicitly signal whether the run
  is active, and optional `force_sync_flag` to request an out-of-band plugin
  telemetry poll.
* `histograms`: named `NamedHistogramMetrics` records backed by shared atomic
  buckets, sum, count, and a readiness flag.

Native nodes and Wasm plugins keep the same atomic pointers they register in
`TelemetryRegistry`. Workers only update those atomics on the fast path; the
background task performs the aggregation and formatting.

## 2. `TelemetryRegistry` — central registry

`TelemetryRegistry` is a `Vec<TelemetryMetrics>` shared through `Arc`. During
system construction each node registers its metrics. Multiple workers running the
same logical pipeline/node register entries with the same qualified `node_id`.

## 3. `TMLiveStats` — broadcast snapshot

`TMLiveStats` is a serializable snapshot (also exporting TypeScript bindings) with
standard integer values:

```text
tmstats_name, counter_names,
counters_pkts, counters_bytes,
rates_pkts, rates_bytes,
is_active_run, histograms
```

`spawn_pipeline_telemetry` broadcasts `TMLiveStats` through a Tokio broadcast
channel. In this repository the channel is consumed only by the Prometheus exporter
at `http://0.0.0.0:9090/metrics`; there is no CLI telemetry subscriber, WebSocket
server, or React UI.

## Pipeline telemetry cadence and aggregation

1. At startup the task sets every node's `force_sync_flag`, waits 10 ms, and
   records an initial counter baseline so the first broadcast can report a real
   rate.
2. The first broadcast follows a 250 ms settle sleep plus a 10 ms sync wait.
   Subsequent intervals sleep 990 ms before the sync wait, giving an approximately
   one-second cadence. Before each sample it requests `force_sync`, waits 10 ms,
   aggregates the registry, computes per-counter packet and byte rates from the
   previous sample, stores the new baseline, and broadcasts each node's snapshot.
3. Entries with the same `node_id` are aggregated. The first entry supplies the
   counter-name order; packet and byte counters are summed across workers, except
   `max_delay_us_5s`, which takes the maximum value. `active_flag` is
   OR-aggregated when present (`Some(true)` wins); if no entry has a flag,
   `is_active_run` falls back to whether any packet counter is greater than zero.
4. Histograms with the same name and bucket length are summed across workers. A
   histogram with a different bucket length logs a warning and is ignored.

## Prometheus exporter

`spawn_metrics_server` listens on port 9090 and serves `/metrics`. It registers
these gauge vectors:

* `wabrix_packets_total` with labels `tmstats_name` and `data_label`
* `wabrix_bytes_total` with labels `tmstats_name` and `data_label`
* `wabrix_packets_per_second` with labels `tmstats_name` and `data_label`
* `wabrix_bytes_per_second` with labels `tmstats_name` and `data_label`
* `wabrix_inspector_max_delay_us_5s` with label `tmstats_name`

For each active snapshot, the exporter sets the packet/byte/rate gauges from the
matching counter index. `max_delay_us_5s` is written to the dedicated
`wabrix_inspector_max_delay_us_5s` gauge instead of the generic vectors.

For an inactive run (`is_active_run == false`):

* `wabrix_inspector_max_delay_us_5s` is removed for that `tmstats_name`.
* The generic gauge series are removed for every counter label except
  `packets_inspected`.
* `packets_inspected` is retained and refreshed so its final flushed value stays
  visible after the run ends.
* Histogram snapshots are kept and refreshed on every broadcast, active or
  inactive. A retired runner flushes its final plugin telemetry before stopping.
  Snapshots are also retained if a broadcast carries an empty `histograms` list
  (for example NIC telemetry).

### Histogram gauges

Histogram snapshots are appended to the `/metrics` response at scrape time as
gauges, not as Prometheus histograms:

* `wabrix_histogram_bucket_count{tmstats_name,histogram,bucket}` — sample count
  in each disjoint bucket; `bucket` is the zero-based bucket index.
* `wabrix_histogram_sum{tmstats_name,histogram}` — cumulative sample sum.
* `wabrix_histogram_count{tmstats_name,histogram}` — total sample count.

There is no `wabrix_packet_delay_seconds` or
`wabrix_packet_delay_microseconds_bucket_count` metric in the current exporter.
To inspect the inspector's delay distribution, query
`wabrix_histogram_bucket_count{tmstats_name="...",histogram="delay"}` or rate its
bucket counts.

## Inspector telemetry

The `inspector_engine` plugin reports eight counters and one histogram named
`delay`:

1. `packets_inspected`
2. `bytes_inspected`
3. `unexpected`
4. `sequence_packets`
5. `sequence_missing`
6. `sequence_out_of_sequence`
7. `sequence_malformed`
8. `max_delay_us_5s`

`max_delay_us_5s` is the maximum delay observed across the latest five telemetry
intervals. Bypass mode skips inspection and does not increment
`packets_inspected` or `bytes_inspected`.

The delay histogram uses fixed 10 µs bins through 1 ms plus an overflow bucket for
delays greater than 1 ms: 100 finite buckets plus the overflow bucket, for 101
disjoint buckets (`MAX_HISTOGRAM_BUCKETS`). Each sample is stored in exactly one
bucket. The histogram also reports cumulative delay sum in microseconds and sample
count.

The packet-engine WIT interface returns counters as `counter(u64)` entries in the
declared order and the histogram as a `hist(histogram)` value. The Wasm host
stores the latest structured snapshot in shared atomics. Telemetry polling
processes idle polls as well, so the last histogram remains available while the
node is not processing packets. The background task sums snapshots from workers
with the same node label.

## NIC telemetry

NIC telemetry is started only for interfaces whose driver is `ice` or `mlx5_core`.
It reads statistics in-process through `SIOCETHTOOL` every second rather than
forking `ethtool`. The exported snapshot uses:

```text
rx_uc_pkts, rx_mc_pkts, rx_bc_pkts,
sw_drops, hw_drops,
tx_uc_pkts, tx_mc_pkts, tx_bc_pkts
```

Its `counters_bytes`, `rates_pkts`, and `rates_bytes` vectors are empty, and its
`histograms` vector is empty. `is_active_run` is the burst state.

Activity is detected from userspace pipeline telemetry (`active_flag` or growth in
summed packet counters) and from NIC counter deltas. On activity the exporter
accumulates burst deltas into the eight counters. Once `idle_ticks` exceeds 50
(~500 ms of idle polls), the burst ends; broadcasts occur while `in_run` is true
or `idle_ticks <= 50`.

Driver counter mappings:

* `ice`: `rx_unicast`, `rx_multicast`, `rx_broadcast`, `rx_dropped` (`sw_drops`),
  `rx_dropped.nic` (`hw_drops`), `tx_unicast`, `tx_multicast`, `tx_broadcast`.
* `mlx5_core`: `rx_vport_unicast_packets`, `rx_vport_multicast_packets`,
  `rx_vport_broadcast_packets`; `sw_drops` sums `rx_out_of_buffer`,
  `rx_xsk_xdp_drop`, and `rx_xsk_oversize_pkts_sw_drop`; `hw_drops` is
  `rx_discards_phy`; TX uses `tx_vport_unicast_packets`,
  `tx_vport_multicast_packets`, and `tx_vport_broadcast_packets`.

Other drivers skip NIC telemetry and log a debug message.

## Runtime diagnostics

The optional `runtime-diagnostics` feature provides timer-path diagnostics for the
generator engine. It reports the number of `process_timers()` calls, rate-weighted
timer cycles credited, requested and available frames, cap-hit counts, maximum
available frames, first and last timer TSC values, the final cycle accumulator,
and available/final-frame histograms when a generation run completes.

The host `wabrix_wasm` crate exposes a matching `runtime-diagnostics` feature
through `wabrix_lib` and the `wabrix` binary. When enabled, it logs final timer
counters for each WASM node, including pipeline name, worker ID, worker index,
allocation shortfalls, routing totals, and mailbox errors.

Diagnostics are disabled by default. Enable host-side logging with:

```bash
cargo build -p wabrix --release --features "wasm,runtime-diagnostics"
```

Enable the extended generator-plugin completion log separately with
`--features runtime-diagnostics` when building `generator_engine` for
`wasm32-wasip2`.
