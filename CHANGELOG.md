# Changelog

## [0.8.0] - 2026-12-26

### Added

- Configurable packet metadata declarations, pipeline-level cache allocation,
  and typed bindings for Wasm nodes.
- Hardware RX timestamp metadata with a TSC fallback, and environment variable
  expansion for node argument paths ending in `_file_path`.
- Per-XSK TX service selection (`sendto` or `poll`) and optional
  `tx_inflight_limit` for NAPI busy-poll mappings, with bounded AF_XDP TX
  servicing and cooperative retain/retry of unsent batches.
- Temporary NAPI busy-poll sysctl configuration and restoration around
  dataplane runs, including per-interface `gro_flush_timeout` and
  `napi_defer_hard_irqs` settings and global `net.core.busy_poll`.
- MLX5 NIC telemetry counters and MSI-X IRQ discovery while preserving ICE
  support.
- Per-instance pipeline addressing `{pipeline}/{instance}[/node][/node_type]`,
  `StopPipeline` control opcode, stop-with-stats lifecycle, and Wasm
  engine-control pipeline stop requests.

### Changed

- Standardized the TOML configuration on required schema version 1. Interfaces,
  UMEMs, workers, pipelines, pipeline nodes, and worker partition requests use
  keyed tables. XSK mappings remain an array of tables with an explicit `iface`
  field and queue arrays; updated examples and documentation.
- Replaced the worker `no_turbo` setting with `turbo`, which defaults to
  `false`.
- Moved TypeScript binding export from Wabrix core to `wabrix_ep`, keeping the
  TypeScript derives on core types.
- Updated `xsk-core` to 0.3.x and `zerocopy` to 0.8 from crates.io, and
  adjusted dependency wiring for the standalone `wabrix_api` repository.
- Unified frame return handling into a single ordered per-worker queue with
  batched TX-completion tokens, retain commands, and precomputed per-partition
  free-frame reserves.
- Split TX processing into dedicated NAPI busy-poll and userspace-ring paths
  and optimized the NAPI path for steady-state batches.
- Reduced hot-path overhead with cached pipeline and node metadata, cached
  generator hot-config lookups, timer-boundary lifecycle sampling, gated RX
  profiling, consolidated TSC reads, and dead-code pruning.
- Updated IRQ discovery to use device `msi_irqs` with `/proc/interrupts`
  fallback, and pinned NAPI busy-poll IRQs to all serving worker cores.
- Stopped unconditional frame-return draining in the worker loop; returns are
  processed through RX refill and burst paths instead.
- Removed legacy timestamp handling from `BatchRx` in favor of metadata
  bindings.
- Reduced PDU copy overhead in interface handling.

### Fixed

- Improved per-partition UMEM refill accounting and RX frame ownership.
- Validated metadata field alignment, offsets, and validity bits when binding
  metadata, and improved RX metadata accessors.
- Preserved final cumulative counters and delay histogram snapshots when runs
  stop, keeping the `packets_inspected` gauge visible and refreshing histograms
  on inactive broadcasts.
- Aggregated stop statistics across sibling pipeline instances into one summary
  and excluded retired instances from the final shutdown summary.
- Rejected non-positive generator PPS in configuration and hot updates, and
  clamped per-worker PPS to at least 1.

### Documentation

- Added packet metadata documentation and refreshed README performance results
  for the 11 Mpps / 10 billion packet Intel E830 run.
- Updated examples and documentation for the schema version 1 configuration,
  per-instance control addresses, bounded TX servicing, NAPI behavior, NIC
  telemetry, lifecycle, headroom, and hot reload, and added metadata and
  Mellanox generator-to-inspector example configurations.

## [0.7.0] - 2026-11-08

### Changed

- Separated reusable plugin implementations and Wasm plugin crates into the
  independent `wabrix_plugins` repository, with its own workspace, build
  settings, and versioned WIT snapshot and sync tooling.
- Simplified `wabrix_api` to a standalone Cargo package containing the generic
  SDK and canonical WIT interfaces; updated the host to use API version 0.7.
- Renamed SDK packet types from `WPdu` to `PduCore` and from `Pdu0` to
  `SharedPdu`, exposed them at the crate root, and updated host packet and
  Wasm mailbox access accordingly.
- Updated example configurations to load Wasm artifacts from the
  `wabrix_plugins` repository's build directory.

### Removed

- Removed the native `TcpNode`, its pipeline registration, and the native TCP
  example, eliminating the host's dependency on `wabrix_plugins`. Configurations
  using `TcpNode` must migrate to the `tcp_engine` Wasm plugin.

## [0.6.1] - 2026-11-07

### Added

- Interactive terminal support with command history, colored output, and log
  forwarding, while retaining stdin command handling for non-interactive use.

### Changed

- Optimized AF_XDP receive and transmit batching, fill-ring refills, frame
  recycling, descriptor setup, wakeups, and diagnostics to reduce dataplane
  overhead.
- Updated packet generation, parsing, and batch handling to use zero-copy
  packet types and more efficient bulk operations.
- Lowered routine WASM timing messages to debug level and tuned the one-worker
  generator example for an 11 Mpps rate and a one-billion-packet limit.

### Fixed

- Preserved NIC frame ownership when transmit wakeups fail and corrected
  completion address handling for UMEM mappings larger than 4 GiB.
- Prevented RX refill starvation on small fill rings; corrected UMEM offsets
  and metadata bounds, and handled wakeup failures without panicking.
- Kept active WASM runtimes available when reload validation fails and retired
  replaced engines away from worker threads.
- Added validation for partition and queue assignments, Wasm mappings, and
  ingress UMEMs.

## [0.6.0] - 2026-11-03

### Added

- Live staged reloading of WASM plugins, including configuration reconciliation
  and background compilation and initialization.
- Shared per-node state for WASM reloads, with versioned layouts and
  append-compatible state upgrades.
- Worker-level CPU frequency controls and configurable generator batch sizes
  and variance.
- WASM reload timing metrics, inspector packet-delay histograms, and a Grafana
  dashboard for observing hitless switchovers.
- Plugin-declared telemetry schemas for packet-engine WASM plugins. The host
  now allocates named counter and histogram storage from each initialized
  plugin's declaration.

### Changed

- Frame ownership now uses UMEM-local frame tokens and compact lookup tables,
  with support for arbitrary partition assignments across UMEM groups.
- Split `XSocket` into dedicated RX and TX modules and improved receive
  batching, frame recycling, and TSC diagnostics.
- Updated timer diagnostics, memory and pipeline architecture documentation,
  TOML examples, and benchmark guidance.
- Bumped the WIT package to 0.2.0. WASM plugin artifacts must be rebuilt
  against the updated interface.
- Hot-reloaded plugins must retain the node's existing telemetry schema.

### Fixed

- Restored turbo-capable CPU frequency limits when `no_turbo` is `false`.

### Documentation

- Added the 17 Mpps latency benchmark results and refreshed the README and
  architecture, headroom, configuration, and WASM reload documentation.

## [0.5.0] - 2026-10-11

This release replaces positional and in-band plugin telemetry with named
out-of-band metrics and extends telemetry to support multiple histograms per
node. Also, massive performance improvements have been achieved.

### Added

- Named counter and histogram records in the WIT telemetry interface.
- Packet-delay histogram export with cumulative counts, sums, and samples.
- Generic multi-histogram aggregation and Prometheus export.
- Stable counter names for filter, generator, inspector, and TCP plugins.
- Updated telemetry snapshots and TypeScript bindings for named counters and
  histograms.
- Bounded per-worker reuse of `Batch` packet storage after downstream batches
  are dropped.

### Changed

- Migrated plugin telemetry from positional `u64` values and in-band markers
  to structured out-of-band records.
- Removed counter-label arrays from node configuration and example TOML files.
- Updated the host, endpoint UI, metrics exporter, and integration tests to
  consume named counters.
- Updated the workspace to the current `xsk-core`, `libbpf-rs`, and Wabrix API
  dependency versions.
- Initialized AF_XDP fill queues during socket creation with preallocated
  addresses via `xsk-core` 0.2.1.
- Refreshed the one-worker generator example for the current benchmark topology
  and packet rate.

### Fixed

- Preserved histogram snapshots during idle Wasm telemetry synchronization.
- Validated histogram bucket schemas while aggregating metrics across workers.
- Skipped serving-core IRQ-affinity checks when an interface has no RX worker
  assigned.

## [0.4.0] - 2026-09-24

This release extends the Wasm dataplane memory model while retaining shared
AF_XDP UMEM ownership across workers and Wasm instances.

### Added

- Shared zero-copy UMEM mappings for multiple Wasm instances. Each instance
  receives a private Wasm heap and mailbox while aliasing the same AF_XDP
  packet pages.
- Custom Wasmtime linear-memory creation that stitches the private Wasm region
  and the shared UMEM into one contiguous mapping.
- Per-instance mailboxes outside the UMEM, so mailbox metadata does not consume
  AF_XDP frames or require fill-queue protection.
- Positive `umem_offset` address translation for Wasm guests. Packet
  descriptors remain UMEM-relative and are translated with
  `umem_offset + desc.addr`.
- Runtime diagnostics for Wasm timer and mailbox accounting.
- NAPI busy-poll configuration and profiling support for AF_XDP workers.

### Changed

- Removed the reserved UMEM area, scratchpad partitions, and shared UMEM
  control block.
- All UMEM frames are now available to AF_XDP queues.
- Updated the Wasm SDK, WIT interface, built-in plugins, and host pipeline to
  use `umem_offset` consistently.
- Simplified worker pipeline configuration and live node configuration updates.
- Updated packet, fill-queue, completion-queue, and descriptor handling to use
  the current `xsk-core` address APIs.

### Fixed

- Corrected packet and mailbox address calculations for the stitched Wasm
  memory layout.
- Improved shutdown and resource lifetime handling for shared UMEM mappings.
- Removed stale reserved-UMEM documentation and configuration fields.

## [0.3.0]

Release before the shared Wasm memory and positive UMEM offset work described
in 0.4.0.

### Added

- NAPI-aware polling, busy-poll configuration, and interface-aware IRQ
  affinity checks.
- SMT-aware pre-flight diagnostics and restoration of interface settings after
  NAPI configuration changes.

### Changed

- Improved AF_XDP receive performance and timestamp telemetry validation.
- Updated the workspace to the xsk-rs 0.10.0 API baseline.

## [0.2.0] - 2026-08-25

Release tag: `f3e9d3c9`.

### Added

- Unified Wasm engines and multi-worker runtime diagnostics.
- Generator-engine token-bucket rate control, runtime diagnostics, SYN and UDP
  generation, protocol selection, and hot-update support.
- Delayed `Running` lifecycle handling and timer-aware worker scheduling.
- TSC timestamp support, Grafana dashboards, and expanded monitoring.
- SMT-aware IRQ affinity warnings and improved data-plane telemetry.

### Fixed

- Preserved SYN timer reservations and added Wasm batch validation.
- Improved data-plane latency and configuration handling.
- Resolved xsk-rs 0.9 dependency issues through local patches.

## [0.1.0] - 2026-08-07

Stable data-plane baseline before the Wasm multi-memory work.

### Added

- Initial workspace split into the core Wabrix crates and public plugin/API
  components.
- AF_XDP dataplane, pipeline, telemetry, configuration, and Wasm host
  foundations.

Release tag: `v0.1.0` (`eef29e7`).
