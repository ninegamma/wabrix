# Wabrix Architecture Overview

Wabrix is a run-to-completion (RTC) userspace networking engine built on AF_XDP, with optional WebAssembly plugins. Its configuration, control plane, and data plane have distinct responsibilities. For frame ownership, socket rings, and addressing details, see [Data Model and Architecture](architecture.md).

## 1. Configuration

* **`WabricksConfig`:** The root configuration requires schema version 1 and contains a typed `wabrix` section, `pipelines`, and optional `layout` positions (accepted for external UI tooling and ignored by the dataplane). Interfaces, UMEMs, XSK mappings, workers, pipelines, pipeline nodes, and worker partition requests use keyed tables. Node `args` and `hot_args` accept primitive strings, integers, floats, booleans, and primitive arrays serialized as `[a,b]`; `node_data` accepts only scalar primitives; `hot_node_data` accepts only string values. All configuration structs reject unknown fields.
* **Validation:** Checks UMEM/ring resource requirements, partition divisibility, queue/worker assignments, metadata declarations and layout, WasmEngine UMEM propagation, and RX/TX ring ownership conflicts before system construction.
* **Translation:** Expands the configuration into runtime worker, socket, and pipeline definitions. It creates each `NodeInstanceId` from its worker ID, pipeline name, node name, and node type, slices node `queues` per worker instance, and resolves per-worker WasmEngine `umem` bindings.

## 2. Initialization (`SystemBuilder`)

* **UMEM groups and partitions:** Allocates shared packet-buffer memory as UMEM groups. A UMEM partition is a contiguous range of frames assigned to one worker. A worker can own partitions in multiple UMEM groups.
* **Wasm memory:** When enabled, Wasm linear memory includes an alias of UMEM and a private mailbox region. The mailbox does not reserve frames at the start of UMEM; all UMEM frames remain available to worker partitions. Reloadable `WasmEngine` instances also map a dedicated shared-state region after the page-aligned UMEM alias.
* **`XSocketRegistry`:** Registers AF_XDP sockets and splits each into `XSocketRx` and `XSocketTx` halves for independent node binding.
* **`FrameRegistry`:** Provides a worker-local allocator for its owned partitions, accessed through thread-local storage without a registry mutex. `return_queue` is a bounded `ArrayQueue<FrameReturnItem>` with capacity 65536; an item is either a `Single(FrameToken)` or a compact `Batch(FrameTokenBatch)` of up to 8 frame indices from one UMEM.
* **`SystemBus`:** Provides one bounded, lock-free `crossbeam_queue::ArrayQueue<FrameReturnItem>` per worker for frame retain/release commands, plus a partition-ID-indexed `partition_directory` and `frame_partition_maps` for ownership and address resolution. A `FrameToken` contains a UMEM group ID and UMEM-local frame index; for `Single` queue commands, the high bit of the UMEM ID marks retain (clear means release). Batch items carry releases only and reject retain tokens. The bus does not transport packet batches.

## 3. Pipeline Construction (`PipelineFactory`)

* **Node instantiation:** Builds executable nodes: `BatchRxNode`, `BatchTxNode`, `PacketGenerator`, `WasmEngine`, `FastParserNode`, and `DropNode`. Unknown node types fail with `Unknown Node Type: ...`.
* **Identity:** Preserves the `NodeInstanceId` created during configuration expansion. Control addressing uses `worker/pipeline/node/type` patterns.
* **DAG resolution:** Resolves configured routes into integer indices for packet routing.

## 4. Data Plane (`PipelineRunner`)

* **Run-to-completion:** A worker runs its pipelines with configured CPU affinity. Source nodes produce packet batches, which the runner routes through the DAG. Nodes process or drop packets in those batches.
* **Frame lifecycle:** Free stashes and SystemBus carry `FrameToken` values (UMEM group ID plus UMEM-local frame index). PDUs carry the UMEM group ID and derive the frame index from the descriptor address. AF_XDP rings carry UMEM-relative byte addresses. Same-owner drops and TX completions normally return directly through the local registry; foreign-owner returns use SystemBus. Foreign TX completions are grouped into `FrameTokenBatch` items with a per-token `Single` fallback; retain commands use `Single` tokens.
* **Synchronization:** The registry is worker-local and frame-return queues are lock-free, but socket ring handles use mutex wrappers. The entire packet path is not lock-free.
* **Control dispatch:** The worker fans incoming control events out to runner queues. Runners drain their control queue at timer boundaries and dispatch events to matching node identities; pipeline-only addresses are handled by the runner itself and are not forwarded to nodes. Node identities and control metadata remain available at runtime.

## 5. Control Plane

* **`SharedSystemState`:** Holds per-pipeline `Arc<ArcSwap<HotPipelineConfig>>` state for atomic publication of hot configuration.
* **Hot updates:** Reconciliation publishes updated `hot_args` and pipeline lifecycle state through `ArcSwap`; runners sample lifecycle state per iteration and `poll_frequency` at timer boundaries. It dispatches `UpdateConfiguration` control events for `WasmEngine` path/hot-node-data changes and `SetOperationalState` events for node `desired_state` changes. Changes to `wabrix.workers`, `wabrix.xsk`, pipeline/node structure, metadata, startup-only node data, and non-Wasm args require a full restart. Reconciliation does not compare routes, queues, `poll_frequency`, pipeline `workers`, interface configs, or UMEM configs, so changes to those fields are not detected by live `apply`.
* **Control events:** Events are fanned out to bounded `crossbeam_channel` queues for each runner. The runner matches `address_pattern` against node identities and invokes `handle_control_event()` on matching nodes. Patterns such as `w0/*/rx_node` allow omitted trailing segments as wildcards.
* **Node data:** Live hot node-data updates are delivered through `UpdateConfiguration` events for supported node types (`TcpNode` or `WasmEngine`); current instantiated production nodes effectively support only `WasmEngine`. They are distinct from the atomic hot-configuration publication and from restart-only `node_data`.

## 6. Telemetry

* **`TelemetryRegistry`:** Populated during system construction and shared through `Arc`. Metrics use `CachePadded<AtomicU64>` counters, optional active/force-sync flags, and structured histogram snapshots.
* **Background polling:** A Tokio task reads metrics, requests node synchronization, aggregates same-node entries across workers, computes rates, and publishes `TMLiveStats` through a Tokio broadcast channel consumed by the Prometheus exporter at `0.0.0.0:9090/metrics`. Telemetry broadcasting is separate from control-event queues; this repository has no CLI telemetry subscriber or WebSocket/React UI server.

## 7. Hardware Receive Flow

1. NIC queue selection depends on the hardware and configuration, including RSS or Flow Director where available.
2. The XDP program redirects selected packets through an XSK map to an AF_XDP socket.
3. A `BatchRxNode` polls its socket using the configured `poll_mode` (`userspace_ring_spin` or `napi_busy_poll`) on its worker and supplies batches to the pipeline DAG.
