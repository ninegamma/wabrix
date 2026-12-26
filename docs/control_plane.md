# WABRIX Control Plane Architecture

The WABRIX control plane manages the lifecycle, configuration, and observability of the high-performance AF_XDP data plane. It operates outside the packet-processing hot path to avoid interfering with the synchronous worker threads.

## Architecture and Runtime

* **Binary Entry Point:** The control plane is hosted within the main `wabrix` binary. It exposes an interactive/piped CLI with the commands `start`, `stop`, `apply [file.toml]` (default `wabrix.toml`), `check`, `ctrl [address_pattern] [opcode] [payload_bytes...]` (defaults: pattern `*`, opcode `1`; payload tokens are parsed as `u8` values), and `shutdown`/`exit`/`quit`. The only network endpoint in this repository is the Prometheus metrics exporter at `http://0.0.0.0:9090/metrics`. There is no REST/WebSocket management API or browser UI server.
* **Asynchronous Execution:** Unlike the data plane, which relies on thread-pinned synchronous polling loops, the control plane is driven by the `tokio` asynchronous runtime for lifecycle commands, the metrics server, and telemetry broadcasting.
* **Error Handling:** The control plane utilizes standard Rust ergonomics, including heap allocations and `anyhow` / `thiserror` for cold-path error handling.

## Configuration and State Reconciliation

* **Declarative Configuration:** System state is defined via TOML configuration files, parsed by the `wabrix_lib::toml_parser::WabricksConfig`.
* **RCU Publication:** Per-pipeline state is published through `arc_swap::ArcSwap<HotPipelineConfig>` in `SharedSystemState`. Workers load the current snapshot on each pipeline iteration or timer boundary.
* **Startup and `apply`:**
  * Each dataplane `start` reloads the configuration from the configured file path; an invalid file leaves the previous known-good configuration in place.
  * While running, `apply <file.toml>` loads the target file and calls `reconcile_config(system_state, &current_config, &target_config)`.
  * A full restart updates the configured file path and restarts the dataplane. Live updates dispatch the generated control events and update the in-memory `current_config` baseline used for later comparisons, without writing the target file to disk. `NoAction` leaves the baseline unchanged. Errors leave the configuration unchanged.
  * While offline, `apply <file.toml>` sets the configured file path and starts the dataplane.
* **Structural vs. Dynamic Updates:**
  * A full restart is triggered by changes to `wabrix.workers` or `wabrix.xsk`, pipeline count/name, node count/ID, node type, `metadata` or `metadata_bindings`, startup `node_data`, non-`WasmEngine` `args`, or `WasmEngine` `args` differing beyond `wasm_file_path`, and by removal of a node `desired_state`.
  * Live updates publish changed pipeline lifecycle state and `hot_args` into the pipeline's RCU configuration. Changed `hot_args` adds the node to the RCU update and applies `NodeDynamicState::update_from_strings`; a changed pipeline lifecycle publishes the new state (for `Running { delay_ms }`, as `Paused` with `startup_delay_ms`; other states set the lifecycle and clear the delay fields; an unchanged lifecycle preserves any pending deadline). RCU is updated only for changed pipelines.
  * A changed `WasmEngine` effective `wasm_file_path` emits an `UpdateConfiguration` event carrying `wasm_file_path`. Changed `wasm_hot_node_data()` emits `UpdateConfiguration` only for node types that support hot node data (`TcpNode` or `WasmEngine`; current production instances effectively use `WasmEngine`), with removed keys tombstoned as empty strings. A changed node `desired_state` emits `SetOperationalState` to `<pipeline>/*/<node_id>/<node_type>` with payload `1` for `Running` and `0` for `Paused`/`Stopping`.
  * Reconciliation does not compare routes, queues, `poll_frequency`, pipeline `workers`, interface configurations, or UMEM configurations. Changes to those fields are not detected by live `apply`.
  * Reconciliation returns an error when a node index is missing or event serialization fails.
  * Bypass is not a pipeline TOML mode or route list. It is implemented through inspector shared state and control events: `SetOperationalState` payload `2` (or `UpdateConfiguration` with `updates["bypass"]` set to `true`/`1`) switches the inspector into bypass, and payloads `0`/`1` switch it back.

## Inter-Thread Communication

* **MPSC Channels:** Control events use bounded `crossbeam-channel` queues. The CLI and reconciliation dispatch `Arc<ControlEvent>` items to the shared control sender.
* **Lock-Free Injection:** A `ControlEvent` contains an `address_pattern`, opcode, and byte payload. The worker drains its control receiver and clones/fans events out to each runner's bounded queue. A runner drains its queue at timer boundaries and matches the pattern against node identities, invoking `handle_control_event()` on matching nodes. Pipeline-only addresses are handled by the runner itself (for example, `StopPipeline` requests runner retirement) and are not forwarded to nodes. `UpdateConfiguration` for a `WasmEngine` node is processed by the runner's Wasm reload controller.
* **Address Patterns:** Patterns use `worker/pipeline/node/type` segments; omitted trailing segments are treated as wildcards. Reconciliation addresses node events with `<pipeline>/*/<node_id>/<node_type>`.

## WebAssembly Plugin Interface

The control plane interacts with Wasm-based processing nodes via the functions defined in the `wabrix.wit` host-guest ABI:

* **Control Events:** The `on-control-event(opcode, payload) -> bool` function is invoked when a `ControlEvent` reaches a matching node. For `WasmEngine`, the host-side reload controller handles `UpdateConfiguration` (including `wasm_file_path` staging) and forwards plugin-level updates to the active runtime.
* Opcodes `0x0000` to `0x0FFF` are reserved for `StandardOpcode` values (e.g., `SetOperationalState`, `FlushState`, `UpdateConfiguration`, `StopPipeline`).
* Opcodes from `0x1000` upwards are reserved for plugin-specific custom commands.
* **Initialization:** The `init-data(data, tsc-frequency)` function is called once when the plugin is instantiated, passing key-value configuration data originating from the TOML `node_data`, `hot_node_data`, selected effective arguments, and metadata bindings.

## Telemetry and Observability

* **Counter Extraction:** A background Tokio task requests out-of-band telemetry from registered nodes, including Wasm plugins' `get-telemetry()` counters and structured histogram snapshots.
* **Broadcast:** Metrics are aggregated into `TMLiveStats` and broadcast over a Tokio broadcast channel consumed by the Prometheus exporter at `0.0.0.0:9090/metrics`. There is no CLI telemetry subscriber, WebSocket server, or React UI in this repository. See [Telemetry Architecture](telemetry.md) for metric names, labels, and inactive-run handling.

# Read-Copy-Update (RCU) vs. Control Events

Both RCU (`ArcSwap`) and Control Events serve distinct, complementary roles in a high-performance data plane. While both facilitate runtime reconfiguration, their memory semantics, payload capabilities, and execution paths differ fundamentally.

## RCU via `ArcSwap` (Declarative State)

RCU mechanisms define continuous state. They represent a snapshot of the world that the pipeline should adhere to continuously.

* **Reasoning:** `ArcSwap` is designed for structural pipeline configurations and simple scalar thresholds that must be evaluated constantly. Variables like `pps_limit`, `batch_size`, `state`, and `wasm_file_path` in `NodeDynamicState` are read on the appropriate batch or iteration boundary. The worker thread does not need to know *when* or *why* the state changed; it only needs to execute based on the current truth.
* **Performance Impact:** The overhead is extremely low. Loading the configuration via `ArcSwap` requires a single atomic read with `Acquire` memory ordering per iteration/batch, rather than per packet. Once the pointer is loaded, accessing `HotPipelineConfig` fields translates to standard memory reads. This pattern avoids cache invalidation unless the control plane explicitly writes a new configuration.

## Control Events (Imperative Actions)

Control Events define discrete actions. They represent specific commands that a node or WebAssembly plugin must execute at a specific moment.

* **Reasoning:** Event queues are required for complex, stateful mutations that target a specific component. Examples include requesting pipeline retirement (`StopPipeline`), updating plugin runtime configuration (`UpdateConfiguration`), or changing operational state (`SetOperationalState`). These operations require structured payloads and execution guarantees that simple atomic swaps cannot provide without reallocating and swapping larger data structures.
* **Performance Impact:** Polling a lock-free queue carries a higher baseline cost than an atomic pointer read. It involves checking queue indices, executing memory barriers, and potential cache-line bouncing if the control plane is actively writing to the queue. Polling the queue at timer boundaries limits the overhead, but processing payloads still consumes CPU cycles that would otherwise be spent on packet forwarding.

---

### Architectural Comparison

| Feature | RCU / `ArcSwap` | Control Events |
| --- | --- | --- |
| **Paradigm** | Declarative State ("What is") | Imperative Actions ("What to do") |
| **Payload Capacity** | Fixed structs, simple scalars | Variable payloads, standard opcodes |
| **Delivery Target** | Broadcast (Pipeline-wide) | Targeted (Specific Node / Plugin) |
| **Worker Execution** | Passive reads during execution | Active processing of opcodes |
| **Fast-Path Cost** | Negligible (Single atomic load per iteration/batch) | Moderate (Queue polling and payload parsing) |

Relying solely on Control Events forces worker threads to manually cache and maintain global state, duplicating memory and increasing branch complexity. Conversely, relying solely on RCU makes complex state transitions impossible without violating zero-copy principles, as the control plane would need to clone and swap the entire routing table or state machine for a single entry update. Using both constructs keeps the hot path optimized for predictable execution while retaining dynamic extensibility.
