# wabrix TOML Configuration Reference

The wabrix configuration file (default: `wabrix.toml`) is passed via the `-c/--config` flag.
Every configuration must declare `schema_version = 1`. Infrastructure,
pipelines, pipeline nodes, and partition requests use keyed tables. Node
argument maps use named tables so each setting has a clear TOML type.
Configuration structs reject unknown fields, except `SavedPosition` entries in
`layout`, where unknown fields are ignored.

---

## Top-Level Structure

The following sketch shows the section layout; its placeholder entries omit
required field values.

```toml
schema_version = 1

[wabrix]           # hardware and memory infrastructure
[wabrix.ifaces."eth0"] # one table per interface, keyed by interface name
[wabrix.umem."0"]      # one table per UMEM, keyed by UMEM ID
[[wabrix.xsk]]           # one mapping table; its `iface` field names the interface
[wabrix.workers."0"]   # one table per worker, keyed by worker ID
[pipelines.forward]     # one table per processing graph
[layout."pipeline/node"] # optional UI position (ignored by dataplane)
```

---

## [wabrix] — Infrastructure

All four sub-keys have defaults; omitted keys use the defaults below.

### wabrix.ifaces — Interface Declarations

Keyed tables of network interfaces used by Wabrix. Non-veth interfaces must exist on the system. Interface names must be unique.

Default: one entry named `lo`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Interface name (e.g. `enp2s0f0np0`). |
| `rxd` | integer | no | NIC RX descriptor ring size. If omitted, interface setup uses the hardware maximum (or `4096` if it cannot be queried). |
| `txd` | integer | no | NIC TX descriptor ring size. If omitted, interface setup uses the hardware maximum (or `4096` if it cannot be queried). |
| `irq_core` | integer | no | CPU core for NIC interrupt affinity. If omitted, affinity depends on poll mode: `napi_busy_poll` uses serving worker cores, while ring-spin uses online CPUs excluding all worker cores. |
| `type` | string | no | Set to `"veth"` to create a virtual ethernet pair. |
| `peer` | string | no | Peer interface name. Required when `type = "veth"`. |
| `namespace` | string | no | Network namespace for the peer. Required for veth unless `master` is set. |
| `master` | string | no | Bridge master interface. Alternative to `namespace` for veth. |
| `mac_if` | string | no | MAC address source interface (veth inherits its MAC from this). |
| `ipnet` | string | no | IP address and prefix length assigned to the interface, e.g. `"192.168.1.1/24"`. |
| `checksum_offload` | boolean | no | Enable TX checksum offload. Default `false`. Interface setup always applies `ethtool -K <target> tx on\|off`; for veth, the target is the peer. |
| `rx_timestamp` | boolean | no | Request hardware RX timestamps through XDP RX metadata. Default `false`. If the driver/kernel cannot provide metadata, startup warns and disables this request for the interface; the RX node still writes RX TSC timestamps to metadata. |
| `napi` | table | no | Interface-wide Linux NAPI busy-poll settings, declared below the interface with `[wabrix.ifaces."<interface>".napi]`. |

Fields within `napi`:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `flush_timeout_ns` | integer | `0` | Interface GRO flush timeout in nanoseconds. |
| `defer_irqs` | integer | `0` | Number of consecutive empty NAPI polls allowed before NIC hard IRQs are re-enabled. `0` re-enables interrupts immediately. |

**Validation:** Non-veth interfaces are checked via `ip link show`. Veth interfaces require `peer` and either `namespace` or `master`.

**Example:**
```toml
schema_version = 1
[wabrix.ifaces."enp2s0f0np0"]
rxd = 8160
txd = 4096
irq_core = 8

[wabrix.ifaces."enp2s0f1np1"]
irq_core = 9
rx_timestamp = true
[wabrix.ifaces."enp2s0f1np1".napi]
flush_timeout_ns = 60000
defer_irqs = 1024

[wabrix.ifaces."veth_wabrix"]
type = "veth"
namespace = "ns-wabrix"
peer = "tap-veth"
mac_if = "enp2s0f0np0"
ipnet = "192.168.177.222/24"
checksum_offload = true

[[wabrix.xsk]]
iface = "enp2s0f0np0"
queues = [0]
umem = 0
rxq_size = 8192
txq_size = 8192
zerocopy = true
```

---

### wabrix.umem — User Memory Regions

Keyed tables of AF_XDP UMEM (shared packet buffer) configurations. At least one is required.

Default: one entry keyed by `"0"` with `frame_size=2048`, `frame_count=65536`, `fq_size=8192`, `cq_size=8192`, `head_room=128`, `partitions=1`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | UMEM identifier. Must be 0–127 (`MAX_UMEM = 128`). Duplicate IDs are rejected. |
| `frame_size` | integer | **yes** | Size in bytes of each frame. Must be a power of 2 and > 0. |
| `frame_count` | integer | **yes** | Total number of frames in the UMEM. Must be > 0 and evenly divisible by `partitions`. The UMEM byte size (`frame_count × frame_size`) must be a multiple of the system's huge-page size; reserve enough huge pages for the UMEM. |
| `fq_size` | integer | **yes** | Fill queue ring size. Must be > 0. |
| `cq_size` | integer | **yes** | Completion queue ring size. Must be > 0. |
| `head_room` | integer | **yes** | Reserved bytes at the start of each frame. Must be < `frame_size`. |
| `partitions` | integer | no | Number of memory partitions (one per worker). Default `1`. Must be ≥ 1. |

**Sizing guidance:** `frame_count` must cover hardware-locked frames (`fq_size + rxq_size + txq_size` per socket) plus the frames needed by the application. Parser validation checks hardware-locked frames with `validate_umem_resources()`.

UMEM memory is mapped with huge pages. For example, with 2 MiB huge pages and a `frame_size` of 2048 bytes, `frame_count` must be a multiple of 1024. If `partitions = 3`, it must satisfy both constraints, so use a multiple of 3072 (for example, `301056`). The host must also have enough huge pages reserved for the UMEM.

**Example:**
```toml
schema_version = 1
[wabrix.umem."0"]
frame_size = 2048
frame_count = 524288
fq_size = 32768
cq_size = 16384
head_room = 128
partitions = 4
```

---

### wabrix.xsk — XDP Socket Mappings

An array of AF_XDP socket mapping tables. Repeat `[[wabrix.xsk]]` for each
mapping; use `iface` to select the interface. Put queues that share settings
in the same mapping's `queues` array. At least one mapping is required.

Default: one mapping for `lo`, queue `[0]`, using UMEM `0`, with
`rxq_size=8192`, `txq_size=8192`, `zerocopy=true`, `xdp_mode="auto"`,
`poll_mode="userspace_ring_spin"`, `tx_service="sendto"`,
`tx_inflight_limit=None`, `napi_poll_timeout_ns=20000`, `busy_poll_ns=20000`,
and `busy_poll_budget=64`.

When a mapping is written explicitly, `rxq_size`, `txq_size`, and `zerocopy`
are required fields.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `iface` | string | **yes** | Interface name. Must match an entry in `ifaces`. |
| `queues` | array of integers | **yes** | Hardware queue IDs to bind (non-empty). |
| `umem` | integer | **yes** | UMEM `id` to attach this socket to. Must exist in `umem`. |
| `rxq_size` | integer | **yes** | RX ring size. Must be a power of 2 and > 0. |
| `txq_size` | integer | **yes** | TX ring size. Must be a power of 2 and > 0. |
| `zerocopy` | boolean | **yes** | Enable AF_XDP zero-copy mode. Requires driver support; use `false` for veth. |
| `xdp_mode` | string | no | XDP attachment mode: `"native"`, `"skb"`, or `"auto"`. Default `"auto"`. `"auto"` selects `"skb"` for interfaces whose name starts with `veth`, `tap`, or `tun`, and `"native"` otherwise. An unknown value warns and falls back to native. |
| `poll_mode` | string | no | RX polling mode: `"userspace_ring_spin"` or `"napi_busy_poll"`. Default `"userspace_ring_spin"`. An unsupported poll mode fails socket creation. |
| `tx_service` | string | no | NAPI TX service method: `"sendto"` (default) or `"poll"`. Selecting `"poll"` requires `poll_mode = "napi_busy_poll"`. |
| `tx_inflight_limit` | integer | no | Fixed cap on submitted-but-uncompleted TX frames. Valid only with `poll_mode = "napi_busy_poll"` and must be between `1` and half of `txq_size` (the effective half-ring limit is at least `1`). Omit it for a batch-derived limit. |
| `napi_poll_timeout_ns` | integer | no | Userspace `poll()` timeout for RX and for TX with `tx_service = "poll"`, in nanoseconds. `0` is nonblocking. Default `20_000`. Must be less than `1_000_000_000`. |
| `busy_poll_ns` | integer | no | Per-socket NAPI busy-poll timeout in nanoseconds. Default `20_000`. |
| `busy_poll_budget` | integer | no | Maximum packets processed per NAPI busy-poll cycle. Default `64`. |

Any change to the `wabrix.xsk` mappings triggers a full dataplane restart on
live `apply`; the reconciliation path compares the whole `wabrix.xsk` array.

When any XSK uses `poll_mode = "napi_busy_poll"`, Wabrix temporarily enables
`net.core.busy_poll` if its current value is zero. It uses the largest
`busy_poll_ns` among those XSK mappings, rounded up to microseconds (for example,
`2000` ns becomes `2` us). An existing nonzero global value is left unchanged.
The global value changed by Wabrix is restored along with the interface NAPI
settings when the dataplane stops or startup fails. Ring-spin-only configurations
do not access this sysctl.

**Example:**
```toml
schema_version = 1
[wabrix.ifaces."enp2s0f0np0"]
[wabrix.ifaces."enp2s0f1np1"]

[wabrix.umem."0"]
frame_size = 2048
frame_count = 65536
fq_size = 8192
cq_size = 8192
head_room = 128

[wabrix.umem."1"]
frame_size = 2048
frame_count = 65536
fq_size = 8192
cq_size = 8192
head_room = 128

[[wabrix.xsk]]
iface = "enp2s0f0np0"
queues = [0, 1]
umem = 0
rxq_size = 4096
txq_size = 4096
zerocopy = true
xdp_mode = "auto"

[[wabrix.xsk]]
iface = "enp2s0f0np0"
queues = [2]
umem = 0
rxq_size = 2048
txq_size = 2048
zerocopy = true
xdp_mode = "auto"

[[wabrix.xsk]]
iface = "enp2s0f1np1"
queues = [0]
umem = 1
rxq_size = 2048
txq_size = 2048
zerocopy = true
xdp_mode = "auto"
poll_mode = "napi_busy_poll"
napi_poll_timeout_ns = 2050
busy_poll_ns = 3000
busy_poll_budget = 1024
```

---

### wabrix.workers — Worker Thread Configuration

Keyed tables of worker threads. At least one is required.

Default: one worker keyed by `"0"` with `core=0`, `turbo=false`, and one
partition request from UMEM `0` (`count=1`). If a worker table is present and
omits `partitions`, the worker owns no partitions.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | Worker identifier. Duplicate worker IDs are rejected. |
| `core` | integer | **yes** | Logical CPU core to pin this worker to. Must be < total available cores. |
| `partitions` | table keyed by UMEM ID | no | UMEM partition requests (see below), each declared as `[wabrix.workers."<worker-id>".partitions."<umem-id>"]`. Default `{}` for an explicit worker table. |
| `turbo` | boolean | no | `true` restores turbo-capable hardware limits; `false` locks frequency at base. Default `false`. See below. |

Each `partitions` entry:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | UMEM `id` to request partitions from. |
| `count` | integer | **yes** | Number of partitions to claim. Must be > 0 and ≤ the UMEM's `partitions` value. Total across all workers cannot exceed the UMEM's `partitions`. |

Each worker has at most one entry per UMEM. When an in-memory configuration
contains repeated requests for the same worker and UMEM, Wabrix combines them
by adding their counts.

**Example:**
```toml
schema_version = 1
[wabrix.umem."0"]
frame_size = 2048
frame_count = 65536
fq_size = 8192
cq_size = 8192
head_room = 128
partitions = 2

[wabrix.umem."1"]
frame_size = 2048
frame_count = 65536
fq_size = 8192
cq_size = 8192
head_room = 128

[wabrix.workers."0"]
core = 9
[wabrix.workers."0".partitions."0"]
count = 1

[wabrix.workers."1"]
core = 10
[wabrix.workers."1".partitions."0"]
count = 1

[wabrix.workers."1".partitions."1"]
count = 1
```

#### Worker CPU frequency settings

Each worker can opt into turbo operation with `turbo = true`. Omitted `turbo`
defaults to `false` and locks the worker to its reported base frequency:

```toml
schema_version = 1
[wabrix.workers."0"]
core = 2
turbo = true

[wabrix.workers."1"]
core = 3
turbo = false

[wabrix.workers."2"]
core = 4
```

- `turbo = true` restores `scaling_min_freq` and `scaling_max_freq` from
  `cpuinfo_min_freq` and `cpuinfo_max_freq`. This removes a previous Wabrix
  base-frequency cap and allows turbo when the system and firmware permit it.
- `turbo = false` sets both `scaling_min_freq` and `scaling_max_freq` to the
  CPU's `base_frequency`. This is the default, including when `turbo` is omitted.

Use TOML booleans (`true` or `false`); quoted strings are rejected. Workers
created by the generator configuration helper also default to `turbo = false`.

The limits apply to the whole Linux cpufreq policy, which can include multiple
logical CPUs. Workers sharing a policy should use consistent settings.
System-wide boost controls and BIOS settings are unchanged. Driver support and
write permissions are required; failures are logged during worker startup.

These settings are applied before the worker enters its packet-processing loop.
Any change to `wabrix.workers` triggers a full data-plane restart on live `apply`
so the new policy is applied. Wabrix leaves the resulting frequency limits in
place when workers stop.

---

## [pipelines.<name>] — Packet Processing Pipelines

Each pipeline is a directed processing graph. Pipelines are optional; there is no default.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Pipeline name. |
| `workers` | array of integers | **yes** | Worker IDs this pipeline runs on. Non-empty. Each worker gets its own instance. |
| `nodes` | table of node tables | **yes** | Processing nodes keyed by node ID (non-empty). |
| `poll_frequency` | integer | no | Timer polling frequency in Hz. Default `1000`. Runtime sampling clamps it with `.max(1)` at timer boundaries. |
| `desired_state` | table | no | Target pipeline lifecycle state (`mode` and optional `delay_ms`). Omitted means the pipeline runs normally. |

Pipelines and individual nodes may set `desired_state` in a nested table. The
supported modes are `running`, `paused`, and `stopping`; `delay_ms` is optional
and applies only to `running`.

```toml
schema_version = 1
[wabrix]
[pipelines."wire"]
workers = [0]
[pipelines."wire".desired_state]
mode = "running"
delay_ms = 1000
[pipelines."wire".nodes."drop"]
type = "DropNode"
```

At startup, `running` with `delay_ms` initializes the pipeline as `Paused` with
a pending startup deadline; the runner switches to `Running` when the deadline
passes. A pipeline-level `desired_state` change on live `apply` is published
through the pipeline RCU configuration and preserves any pending deadline when
the lifecycle did not change.

Node-level `desired_state` is separate: at startup it sends a
`SetOperationalState` control event addressed to `"*"` with payload `1` for
`running` and `0` for `paused`/`stopping`. On live `apply`, a changed node
`desired_state` sends `SetOperationalState` to
`<pipeline>/*/<node_id>/<node_type>`; removing a previously set node
`desired_state` forces a full restart.

---

### [pipelines.<name>.nodes.<node_id>] — Processing Nodes

Each pipeline contains a keyed table of processing nodes. The node ID is the
table key; `routes` entries refer to those keys.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Node identifier, unique within the pipeline. |
| `type` | string | **yes** | Node type (see node types below). Unknown node types fail with `Unknown Node Type: ...`. |
| `routes` | array of strings | no | Node IDs that receive packets from this node. Default `[]`. All referenced IDs must exist in the same pipeline. `BatchRxNode`, `PacketGenerator`, and `FastParserNode` require `routes[0]`; `WasmEngine` routes are optional and capped at 255. |
| `queues` | array of integers | no | Hardware queue IDs. Required for `BatchRxNode` and `BatchTxNode`; must be non-empty with length equal to the pipeline's `workers` array length, and `queues[i]` maps to `workers[i]`. Each referenced queue must exist in an XSK mapping for the node's interface, and the worker assigned to that queue must own a partition from the queue's UMEM. During expansion, each worker instance receives `queues[worker_index]` (or an empty list when `queues` is omitted). |
| `metadata` | table keyed by metadata key | no | Custom packet metadata declarations, supported only on `WasmEngine` nodes. See [Packet Metadata](metadata.md). |
| `args` | table | no | Node-specific key/value arguments. Values may be strings, integers, floats, booleans, or arrays of those primitives; non-string scalars are converted to strings and primitive arrays serialize as `[a,b]`. Nested tables and other value types are rejected. Default `{}`. |
| `hot_args` | table | no | Live-updatable key/value arguments. Same value types as `args`. Take precedence over `args` via `effective_arg()`. See [Hot Args](#hot-args) below. |
| `node_data` | table | no | Startup state/configuration shared by native and Wasm nodes. Accepts only scalar strings, integers, floats, or booleans (converted to strings); arrays are rejected. |
| `hot_node_data` | table | no | Runtime configuration delivered through `UpdateConfiguration` (opcode 3) for supported nodes. Plain string-to-string map; non-string values are rejected. See [Hot Node Data](#hot-node-data) below. |
| `desired_state` | table | no | Target operational state for this node. Same `mode`/`delay_ms` syntax as pipeline `desired_state`. |

Fields not listed here (for example `labels`) are rejected by the parser.
`metadata_bindings` and `serving_worker_cores` are internal derived fields, not
TOML inputs.

For packet metadata declarations and their cache bindings, see
[Packet Metadata](metadata.md).

---

### Hot Args

`hot_args` is a TOML sub-table written as
`[pipelines.<name>.nodes.<node_id>.hot_args]` that holds parameters which can
be updated at runtime without restarting the dataplane.

**Key properties:**

- **Startup:** Node construction reads effective arguments (`effective_arg()` checks
  `hot_args` first and falls back to `args`) for initial fields such as
  PacketGenerator `pps`, `batch_size`, `packet_count`, `dst`, `dst_ip`,
  `dst_mac`, and WasmEngine `wasm_file_path`. The Generator RCU dynamic state
  starts `Idle` regardless of `autostart`; live `state` hot args drive
  start/stop transitions.
- **Live update:** The CLI command `apply <file.toml>` while the dataplane is
  running reconciles the target configuration against the current baseline.
  Changed `hot_args` are published into the pipeline's `ArcSwap` RCU config, and
  workers read the new values on their next iteration/batch boundary without
  restarting the dataplane. There is no GUI or REST endpoint in this repository;
  live updates are applied through this CLI reconciliation path.
- **Persistence:** A live `apply` updates the in-memory `current_config`
  baseline used for future comparisons, but does not write the target TOML to
  disk. An offline `apply` sets the configured file path and starts the
  dataplane.
- **Syntax:** Use TOML table sections for `args`, `hot_args`, and node data:

```toml
schema_version = 1
[wabrix]
[pipelines.example]
workers = [0]
[pipelines.example.nodes."pctgen"]
type = "PacketGenerator"
routes = ["drop"]
[pipelines.example.nodes."pctgen".args]
umem = 0
[pipelines.example.nodes."pctgen".hot_args]
state = "start"
pps = 1024
batch_size = 256
packet_limit = 10000
[pipelines.example.nodes."drop"]
type = "DropNode"
```

**Supported live keys per node type:**

| Node type | Key | Description |
|-----------|-----|-------------|
| `PacketGenerator` | `state` | `"start"` sets `Generating`, `"stop"` sets `Idle`; other values are ignored. |
| `PacketGenerator` | `pps` | Packets per second. Same format as startup `pps`; must parse and be > 0. |
| `PacketGenerator` | `packet_limit` | Total packets per run before stopping. Same suffixed-number format; `0` means unlimited. Parse errors log a message mentioning `packet_count`. |
| `PacketGenerator` | `batch_size` | Packets generated per batch. Integer `1`–`768` (`MAX_BATCH_SIZE = 768`). |
| `WasmEngine` | `wasm_file_path` | New component path; triggers the staged Wasm hot-reload path when other arguments are unchanged. |
| `WasmEngine` | `sequence_check` | Folded into `wasm_hot_node_data` and delivered through `UpdateConfiguration`. |

Other `hot_args` keys are not applied by live updates. For `PacketGenerator`,
startup-only effective arguments `dst`, `dst_ip`, `dst_mac`, and `packet_count`
are ignored by `update_from_strings`; use `packet_limit` for live packet-count
updates. `dst_ip` and `dst_mac` values in the RCU Generator dynamic state are
still read by the node, but live updates do not change them.

`NodeDynamicState::Inspector` includes a `drop_probability` live field, but no
current production node type instantiates that variant.

> **Note:** For `PacketGenerator`, the inter-batch gap is derived from both `pps` and `batch_size` together (`gap = max(0, (tsc_freq / pps) * batch_size - 2000)` TSC cycles, saturating). Both must be updated consistently: setting `pps=16` with `batch_size=256` (default) produces about a 16-second gap, not a 1-second gap.

---

### Hot Node Data

`hot_node_data` is a plain TOML table of string values:
`[pipelines.<name>.nodes.<node_id>.hot_node_data]`. Values must be strings;
non-string values are rejected.

- At startup, `WasmEngine` merges `node_data`, `hot_node_data`, `hot_args.sequence_check`,
  args-only `batch_size`/`batch_size_variance`, and metadata bindings into the
  initial startup data passed to `init-data(data, tsc-frequency)`.
- On live `apply`, a changed `wasm_hot_node_data()` diff emits an
  `UpdateConfiguration` (opcode 3) control event carrying a serialized
  `HotWasmPayload`. Removed keys are tombstoned with an empty string.
- Reconciliation accepts hot node-data updates only for node types listed by
  `supports_hot_node_data` (`TcpNode` and `WasmEngine`). Current production node
  instantiation supports only `WasmEngine` among those types, so live
  `hot_node_data` updates are effectively WasmEngine-only. A changed hot-data map
  for another node type forces a full restart.
- `node_data` changes are always restart-only.

### Live Apply and Reconciliation Scope

When the dataplane is running, `apply <file.toml>` compares the target
configuration against the current baseline:

- A full restart is triggered by changes to `wabrix.workers`, `wabrix.xsk`,
  pipeline count/name, node count/ID, node type, metadata declarations or
  bindings, non-Wasm `args`, `node_data`, or `WasmEngine` `args` other than
  `wasm_file_path`. On a full restart, the configured file path is updated and
  the dataplane starts again.
- Live updates dispatch `SetOperationalState` for changed node `desired_state`,
  `UpdateConfiguration` for Wasm path/hot-data changes, and publish RCU updates
  for changed pipeline lifecycle or `hot_args`.
- Reconciliation does **not** compare `routes`, `queues`, `poll_frequency`,
  pipeline `workers`, interface configurations, or UMEM configurations. Changes
  to those fields are not detected by live `apply`.

---

### Node Types

Current instantiated node types are `BatchRxNode`, `BatchTxNode`,
`PacketGenerator`, `WasmEngine`, `FastParserNode`, and `DropNode`. Any other
node type fails node construction with `Unknown Node Type: <type>`.

#### `BatchRxNode` — Hardware RX source

Receives packets from an AF_XDP socket.

Requires `routes[0]`, `args.interface`, and a non-empty `queues` array with one
queue per pipeline worker. Each referenced queue must exist in an XSK mapping.

| `args` key | Required | Description |
|------------|----------|-------------|
| `interface` | **yes** | Interface name (must be in `ifaces`; args-only). |
| `batch_size` | no | Maximum packets per receive call. Effective arg; default `64`, must be > 0 and at most `768`. |

There is no `source_type` argument.

---

#### `BatchTxNode` — Hardware TX sink

Transmits packets through an AF_XDP socket.

Short or failed submissions retain the unsent suffix in packet order. The
pipeline retries at the TX node on subsequent worker iterations, holding new
ingress and packet-producing timers until the pending branch drains. Control
events and other pipelines continue running. A persistent TX failure therefore
stalls that pipeline; shutdown releases its retained frames.

With `poll_mode = "napi_busy_poll"`, TX admits at most one burst of uncompleted
frames, including frames already consumed by the driver. By default, the window
is derived from the batch size (clamped to 64–768 frames) and capped at half the
TX ring (one frame for a one-entry ring). Set `tx_inflight_limit` to hold the
window at a fixed frame count while changing generator batch size; for example,
`tx_inflight_limit = 192` keeps a 192-frame window with a 256-frame batch.
The configured limit must fit within half of `txq_size`. The allocated ring size
is capacity, not a target queue depth. Exhausting the window retains the unsent
suffix and backpressures upstream instead of accumulating a ring-sized backlog.

TX services NAPI immediately after submitting a burst and before admitting more
when the previous frames have not completed. Each service phase makes at most
eight calls and stops if neither the ring nor completions progress, so a stalled
NIC cannot monopolize the worker. `tx_service = "sendto"` uses xsk-core's
`TxQueue::wakeup()` even when `NEED_WAKEUP` is clear. On Linux 7.0, that
nonblocking `sendto()` path explicitly runs socket NAPI busy polling before
checking the wakeup flag.

Alternatively, `tx_service = "poll"` uses `POLLOUT` with the configured
`napi_poll_timeout_ns`. A positive timeout allows the kernel to run its busy-poll
loop; `0` performs a nonblocking check. Poll-based NAPI servicing relies on the
global `net.core.busy_poll` setting, which Wabrix enables for the dataplane run.
The selected method is also used during idle TX maintenance. Both methods
recheck ring space even when `poll()` reports no socket readiness.

Outside NAPI mode, the normal `NEED_WAKEUP` check still applies after posting
descriptors. The profiling log's `napi_service[mode=...,post_submit=...]`
identifies the method and eager service calls. `progress` includes reclaimed
completions; `freed_slots` measures TX ring capacity gained rather than socket
readiness. `tx_window[limit_max=...,inflight_max=...,limited_calls=...]` reports
the admission window, peak uncompleted frames, and attempts limited by it.
`unsubmitted` counts packets left over per attempt, including repeated retries.
`input` also counts retry offers; `cycles/submitted_packet` uses actual
submissions as its denominator for performance comparisons.
TX also reclaims completions at the pipeline's `poll_frequency` and services
descriptors still in its TX ring after input stops. This prevents a full
completion ring from stranding the final packets. `idle[calls=...,services=...]`
reports this maintenance work separately. Startup logs include the socket's
NAPI ID; a nonzero ID is necessary for direct socket NAPI servicing.

Requires a non-empty `queues` array with one queue per pipeline worker, and
`args.interface`. Routes are not required.

| `args` key | Required | Description |
|------------|----------|-------------|
| `interface` | **yes** | Interface name (must be in `ifaces`; args-only). |

There is no `sink_type` argument.

---

#### `PacketGenerator` — Synthetic traffic source

Generates packets at a configurable rate. Does not use `queues`. Requires
`routes[0]`.

`args` keys (static — require dataplane restart to change):

| `args` key | Required | Description |
|------------|----------|-------------|
| `umem` | **yes** | UMEM `id` to allocate frames from. Numeric, args-only. |
| `autostart` | no | Lowercase comparison against `"true"` sets the node's own initial `GenState` to `Generating` (otherwise `Idle`). The pipeline RCU Generator dynamic state starts `Idle` regardless of `autostart`, and the node synchronizes to that RCU state. |
| `wasm_file_path` | no | Path to a WASM module that fills packet payloads. Args-only; environment expansion applies to keys ending `_file_path`. |
| `no-packets` | no | Legacy fallback for packet count when `packet_count` is absent or invalid. Same suffixed-number format. |

Effective startup arguments (may be in `args` or `hot_args`; `hot_args` takes precedence):

| Effective argument | Required | Description |
|--------------------|----------|-------------|
| `pps` | **yes** | Packets per second. Parser requires it and rejects missing/invalid/zero values. Accepts a plain integer (`1000`), decimal with suffix (`2.5M`, `10k`, `1G`), or `"max"`. |
| `batch_size` | no | Packets per generation batch. Default `256`. Startup rejects values above `768`; live updates require `1`–`768`. |
| `packet_count` | no | Total packets per run before stopping. Same format as `pps`; `0` means unlimited. Startup-only; live key is `packet_limit`. |
| `dst` | no | Combined `"ip:mac"` destination (split at the first colon). `dst_ip`/`dst_mac` take precedence when present. |
| `dst_ip` | no | Destination IPv4 address. Default `192.168.177.1`. |
| `dst_mac` | no | Destination MAC address. Default `08:bf:b8:0a:0b:0c`. |

`src_mac` is derived by following the first route chain to the first
`BatchTxNode` or `BatchRxNode` interface and reading that interface's MAC; if
none is found or readable, the generator uses `00:00:00:00:00:00`.

Telemetry counters registered for a `PacketGenerator` are `total_generated`,
`pkts_this_run`, `total_cycles`, and `pps_last_run`, with `tm_is_running` as the
active flag. There is no `no-zerocopy` argument.

---

#### `WasmEngine` — Full WASM packet processor

Runs a WASM module that processes each incoming packet and routes output.
Routes are optional; a node may declare up to 255 routes.

| Argument | Required | Description |
|----------|----------|-------------|
| `wasm_file_path` | **yes** | Path to the `.wasm` module. Effective arg: `hot_args` takes precedence over `args`. `$NAME` and `${NAME}` environment variables are expanded when the configuration is loaded; the referenced variable must be set. A live change triggers the staged hot-reload path when other `args` are equal. |
| `umem` | **yes** | UMEM `id` frames belong to. Args-only scalar numeric value, or for multi-worker pipelines an array with one value per worker. Array length must match pipeline `workers` length, and the configured set must cover every UMEM reachable from upstream nodes. |

Environment-variable expansion applies to node argument keys ending in
`_file_path` in both `args` and `hot_args`. It also applies to
`PacketGenerator.wasm_file_path`; expansion does not run a shell, perform
command substitution, word splitting, or tilde expansion. Unset variables and
malformed `$NAME`/`${NAME}` references produce configuration errors.

```toml
schema_version = 1
[wabrix]
[pipelines.example]
workers = [0]
[pipelines.example.nodes."gen"]
type = "PacketGenerator"
routes = ["filter"]
[pipelines.example.nodes."gen".args]
umem = 0
pps = 1000
[pipelines.example.nodes."filter"]
type = "WasmEngine"
routes = ["drop"]
[pipelines.example.nodes."filter".args]
umem = 0
[pipelines.example.nodes."filter".hot_args]
wasm_file_path = "${HOME}/plugins/filter.wasm"
[pipelines.example.nodes."drop"]
type = "DropNode"
```

Startup data passed to the plugin's `init-data(data, tsc-frequency)` merges:

1. `node_data` scalar values
2. `hot_node_data` string values
3. `hot_args.sequence_check` (for WasmEngine)
4. args-only `batch_size` and `batch_size_variance`
5. generated `wabrix.metadata.<key> = "<type>:<byte_offset>"` bindings

For a later hot reload, the stable base startup data is `node_data` plus
metadata bindings and args-only `batch_size`/`batch_size_variance`, merged with
the latest `hot_node_data` and `sequence_check` values.

Custom packet metadata declarations are supported only on `WasmEngine` nodes;
see [Packet Metadata](metadata.md).

---

#### `FastParserNode` — Protocol header parser

Parses Ethernet/IP/TCP/UDP headers and annotates frames for downstream nodes.

Requires `routes[0]`. No required `args` and takes no `queues`.

---

#### `DropNode` — Packet discard sink

Silently drops all received packets. No required `args`, `queues`, or `routes`.
Registers a `dropped` telemetry counter.

---

## [layout] — UI Layout State

Stores optional frontend node positions. This repository has no frontend/UI
server; the layout is accepted and preserved by the configuration parser but
ignored by the dataplane.

Keys are strings of the form `"pipeline_name/node_id"` or infrastructure identifiers like `"worker_0"`, `"umem_0"`, `"xsk_0"`, `"iface_enp2s0f0np0"`.

| Field | Type | Description |
|-------|------|-------------|
| `x` | float (`f32`) | X coordinate in the canvas. |
| `y` | float (`f32`) | Y coordinate in the canvas. |

**Example:**
```toml
schema_version = 1
[wabrix]
[layout."my_pipeline/rx_source"]
x = 207.23
y = 335.46
```

---

## Full Configuration Example

```toml
schema_version = 1

[wabrix.ifaces."enp2s0f0np0"]
rxd = 8160
txd = 4096
irq_core = 8

[wabrix.ifaces."enp2s0f1np1"]
rxd = 8160
txd = 4096
irq_core = 8

[wabrix.umem."0"]
frame_size = 2048
frame_count = 262144
fq_size = 65536
cq_size = 65536
head_room = 128
partitions = 2

[[wabrix.xsk]]
iface = "enp2s0f0np0"
queues = [0]
umem = 0
rxq_size = 32768
txq_size = 8192
zerocopy = true

[[wabrix.xsk]]
iface = "enp2s0f1np1"
queues = [0]
umem = 0
rxq_size = 32768
txq_size = 8192
zerocopy = true

[wabrix.workers."0"]
core = 9
[wabrix.workers."0".partitions."0"]
count = 1

[wabrix.workers."1"]
core = 10
[wabrix.workers."1".partitions."0"]
count = 1

[pipelines."wire_f0_to_f1"]
workers = [0]

[pipelines."wire_f0_to_f1".nodes."rx"]
type = "BatchRxNode"
routes = ["tx"]
queues = [0]
[pipelines."wire_f0_to_f1".nodes."rx".args]
interface = "enp2s0f0np0"
batch_size = 256

[pipelines."wire_f0_to_f1".nodes."tx"]
type = "BatchTxNode"
queues = [0]
[pipelines."wire_f0_to_f1".nodes."tx".args]
interface = "enp2s0f1np1"

[pipelines."wire_f1_to_f0"]
workers = [1]

[pipelines."wire_f1_to_f0".nodes."rx"]
type = "BatchRxNode"
routes = ["tx"]
queues = [0]
[pipelines."wire_f1_to_f0".nodes."rx".args]
interface = "enp2s0f1np1"
batch_size = 256

[pipelines."wire_f1_to_f0".nodes."tx"]
type = "BatchTxNode"
queues = [0]
[pipelines."wire_f1_to_f0".nodes."tx".args]
interface = "enp2s0f0np0"
```

---

## Key Constraints Summary

| Rule | Detail |
|------|--------|
| UMEM `id` | 0–127 (`MAX_UMEM = 128`); duplicate IDs rejected |
| `frame_size` | Power of 2, > 0 |
| `partitions` | ≥ 1 |
| `rxq_size` / `txq_size` | Power of 2, > 0 |
| `head_room` | < `frame_size` |
| Frame count | `frame_count` % `partitions` == 0, and `frame_count × frame_size` must be a multiple of the system huge-page size; reserve enough huge pages |
| Worker `core` | < total logical CPUs on the system |
| Worker IDs | Unique |
| Node `queues` length | Required for Rx/Tx nodes; non-empty and must equal pipeline `workers` length; queues must exist in XSK mappings |
| RX/TX ring ownership | Same interface/queue/direction ring cannot be assigned to multiple workers; RX and TX halves may have different owners |
| `pps` format | Integer, decimal, `k`/`m`/`g` suffix, or `"max"` |
| `batch_size` | Maximum `768` (`MAX_BATCH_SIZE`); PacketGenerator live updates require 1–768 |
| WasmEngine routes | At most 255 |
| WasmEngine UMEM | All upstream sources must use a UMEM listed in the node binding; scalar or array entries map to pipeline workers |
| Partition allocation | Total requested across workers ≤ UMEM `partitions` |
| `tx_service = "poll"` | Requires `poll_mode = "napi_busy_poll"` |
| `tx_inflight_limit` | Requires `napi_busy_poll`; value in `1..=max(1, txq_size/2)` |
| `napi_poll_timeout_ns` | Less than `1_000_000_000` |
| Node metadata declarations | Only `WasmEngine`; keys non-empty and unique; read-only fields cannot set `cache_preferred`; writers cannot set `cache_preferred = false` |
