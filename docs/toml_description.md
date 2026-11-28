# wabrix TOML Configuration Reference

The wabrix configuration file (default: `wabrix.toml`) is passed via the `-c/--config` flag.
Every configuration must declare `schema_version = 1`. Infrastructure,
pipelines, pipeline nodes, and partition requests use keyed tables. Node
argument maps use named tables so each setting has a clear TOML type.

---

## Top-Level Structure

```toml
schema_version = 1

[wabrix]           # hardware and memory infrastructure
[wabrix.ifaces."eth0"] # one table per interface, keyed by interface name
[wabrix.umem."0"]      # one table per UMEM, keyed by UMEM ID
[[wabrix.xsk]]           # one mapping table; its `iface` field names the interface
[wabrix.workers."0"]   # one table per worker, keyed by worker ID
[pipelines.forward]     # one table per processing graph
[layout."pipeline/node"] # optional UI position
```

---

## [wabrix] — Infrastructure

All four sub-keys have defaults, but in practice `umem`, `xsk`, and `workers` must be set explicitly for any real workload.

### wabrix.ifaces — Interface Declarations

Keyed tables of network interfaces used by Wabrix. Non-veth interfaces must exist on the system.

Default: one entry named `lo`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Interface name (e.g. `enp2s0f0np0`). |
| `rxd` | integer | no | NIC RX descriptor ring size. |
| `txd` | integer | no | NIC TX descriptor ring size. |
| `irq_core` | integer | no | CPU core for NIC interrupt affinity. |
| `type` | string | no | Set to `"veth"` to create a virtual ethernet pair. |
| `peer` | string | no | Peer interface name. Required when `type = "veth"`. |
| `namespace` | string | no | Network namespace for the peer. Required for veth unless `master` is set. |
| `master` | string | no | Bridge master interface. Alternative to `namespace` for veth. |
| `mac_if` | string | no | MAC address source interface (veth inherits its MAC from this). |
| `ipnet` | string | no | IP address and prefix length assigned to the interface, e.g. `"192.168.1.1/24"`. |
| `checksum_offload` | boolean | no | Enable TX checksum offload. Default `false`. For veth, targets the peer. |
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
[wabrix.ifaces."enp2s0f1np1".napi]
flush_timeout_ns = 60000
defer_irqs = 1024

[wabrix.ifaces."veth_wabrix"]
type = "veth"
namespace = "ns-wabrix"
peer = "tap-veth"
mac_if = "enp2s0f0np0"
ipnet = "192.168.177.222/24"
```

---

### wabrix.umem — User Memory Regions

Keyed tables of AF_XDP UMEM (shared packet buffer) configurations. At least one is required.

Default: one entry keyed by `"0"` with `frame_size=2048`, `frame_count=65536`, `fq_size=8192`, `cq_size=8192`, `head_room=128`, `partitions=1`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | UMEM identifier. Must be 0–255. |
| `frame_size` | integer | **yes** | Size in bytes of each frame. Must be a power of 2 and > 0. |
| `frame_count` | integer | **yes** | Total number of frames in the UMEM. Must be > 0 and evenly divisible by `partitions`. The UMEM byte size (`frame_count × frame_size`) must be a multiple of the system's huge-page size; reserve enough huge pages for the UMEM. |
| `fq_size` | integer | **yes** | Fill queue ring size. Must be > 0. |
| `cq_size` | integer | **yes** | Completion queue ring size. Must be > 0. |
| `head_room` | integer | **yes** | Reserved bytes at the start of each frame for metadata headers. Must be < `frame_size`. |
| `partitions` | integer | no | Number of memory partitions (one per worker). Default `1`. Must be ≥ 1. |

**Sizing guidance:** `frame_count` must cover hardware-locked frames (`fq_size + rxq_size + txq_size` per socket) plus the frames needed by the application.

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

Default: one mapping for `lo`, queue `0`, using UMEM `0`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `iface` | string | **yes** | Interface name. Must match an entry in `ifaces`. |
| `queues` | array of integers | **yes** | Hardware queue IDs to bind (non-empty). |
| `umem` | integer | **yes** | UMEM `id` to attach this socket to. Must exist in `umem`. |
| `rxq_size` | integer | **yes** | RX ring size. Must be a power of 2 and > 0. |
| `txq_size` | integer | **yes** | TX ring size. Must be a power of 2 and > 0. |
| `zerocopy` | boolean | **yes** | Enable AF_XDP zero-copy mode. Requires driver support; use `false` for veth. |
| `xdp_mode` | string | no | XDP attachment mode: `"native"`, `"skb"`, or `"auto"`. Default `"auto"`. |
| `poll_mode` | string | no | RX polling mode: `"userspace_ring_spin"` or `"napi_busy_poll"`. Default `"userspace_ring_spin"`. |
| `tx_service` | string | no | NAPI TX service method: `"sendto"` (default) or `"poll"`. Selecting `"poll"` requires `poll_mode = "napi_busy_poll"`. Changing it requires a dataplane restart. |
| `tx_inflight_limit` | integer | no | Fixed cap on submitted-but-uncompleted TX frames in NAPI mode. Must be between `1` and half of `txq_size` (minimum effective half-ring limit is `1`). Omit it for a batch-derived limit. Changing it requires a dataplane restart. |
| `napi_poll_timeout_ns` | integer | no | Userspace `poll()` timeout for RX and for TX with `tx_service = "poll"`, in nanoseconds. `0` is nonblocking. Default `20_000`. |
| `busy_poll_ns` | integer | no | Per-socket NAPI busy-poll timeout in nanoseconds. Default `20_000`. |
| `busy_poll_budget` | integer | no | Maximum packets processed per NAPI busy-poll cycle. Default `64`. |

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

Default: one worker keyed by `"0"` with `core=0` and `turbo=false`.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | Worker identifier. |
| `core` | integer | **yes** | Logical CPU core to pin this worker to. Must be < total available cores. |
| `partitions` | table keyed by UMEM ID | no | UMEM partition requests (see below), each declared as `[wabrix.workers."<worker-id>".partitions."<umem-id>"]`. Default `{}`. |
| `turbo` | boolean | no | `true` restores turbo-capable hardware limits; `false` locks frequency at base. Default `false`. See below. |

Each `partitions` entry:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | integer | **yes** | UMEM `id` to request partitions from. |
| `count` | integer | **yes** | Number of partitions to claim. Must be > 0 and ≤ the UMEM's `partitions` value. Total across all workers cannot exceed the UMEM's `partitions`. |

Each worker has at most one entry per UMEM. When saving an in-memory
configuration with repeated requests for the same worker and UMEM, Wabrix
combines them by adding their counts.

**Example:**
```toml
schema_version = 1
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
Changing worker settings through `apply` triggers a full data-plane restart so
the new policy is applied. Wabrix leaves the resulting frequency limits in place
when workers stop.

---

## [pipelines.<name>] — Packet Processing Pipelines

Each pipeline is a directed processing graph. Pipelines are optional; there is no default.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Pipeline name. |
| `workers` | array of integers | **yes** | Worker IDs this pipeline runs on. Non-empty. Each worker gets its own instance. |
| `nodes` | table of node tables | **yes** | Processing nodes keyed by node ID (non-empty). |

Pipelines and individual nodes may set `desired_state` in a nested table. The
supported modes are `running`, `paused`, and `stopping`; `delay_ms` is optional
and applies only to `running`.

```toml
schema_version = 1
[pipelines."wire"]
workers = [0]
[pipelines."wire".desired_state]
mode = "running"
delay_ms = 1000
```

---

### [pipelines.<name>.nodes.<node_id>] — Processing Nodes

Each pipeline contains a keyed table of processing nodes. The node ID is the
table key; `routes` entries refer to those keys.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| table key | string | **yes** | Node identifier, unique within the pipeline. |
| `type` | string | **yes** | Node type (see node types below). |
| `routes` | array of strings | no | Node IDs that receive packets from this node. Default `[]`. All referenced IDs must exist in the same pipeline. |
| `queues` | array of integers | no | Hardware queue IDs. Length must equal the pipeline's `workers` array length; `queues[i]` maps to `workers[i]`. Required for `BatchRxNode` and `BatchTxNode` when binding to a hardware queue. |
| `labels` | array of strings | no | Metric label names for WASM output routes. |
| `args` | table | no | Node-specific key/value arguments. Values may be strings, integers, floats, or booleans (non-string values are converted to strings). Default `{}`. |
| `hot_args` | table | no | Live-updatable key/value arguments. Same value types as `args`. Take precedence over `args` for the same key. See [Hot Args](#hot-args) below. |
| `node_data` | table | no | Initial state/configuration passed into WASM modules. Same value types as `args`. |

For packet metadata declarations and their cache bindings, see
[Packet Metadata](metadata.md).

---

### Hot Args

`hot_args` is a TOML sub-table written as
`[pipelines.<name>.nodes.<node_id>.hot_args]` that holds parameters which can
be updated at runtime without restarting the dataplane.

**Key properties:**

- **Startup:** Values are parsed once and loaded into the node's typed `NodeDynamicState` alongside the values from `args`. Where the same key appears in both, `hot_args` takes precedence (via `effective_arg()`).
- **Live update:** The GUI "⚡ APPLY LIVE UPDATE" button pushes changed `hot_args` to the running dataplane via `POST /api/pipeline/update`. Workers pick up the new values on the next batch boundary with no downtime.
- **Persistence:** A live update writes the new values to the in-memory base config, so a subsequent "File → Save to Disk" captures them. They are not auto-written to disk on update.
- **Syntax:** Use a TOML table section for `args`, `hot_args`, and node data:

```toml
schema_version = 1
[pipelines.example]
workers = [0]
[pipelines.example.nodes."pctgen"]
type = "PacketGenerator"
[pipelines.example.nodes."pctgen".args]
umem = 0
[pipelines.example.nodes."pctgen".hot_args]
pps = 1024
batch_size = 256
packet_count = 10000
dst_ip = "192.168.177.1"
dst_mac = "08:bf:b8:0a:0b:0c"
```

**Supported keys per node type:**

| Node type | Key | Description |
|-----------|-----|-------------|
| `PacketGenerator` | `pps` | Packets per second. Same format as `args.pps`. |
| `PacketGenerator` | `batch_size` | Packets generated per batch. Must be 1–512. |
| `PacketGenerator` | `packet_count` | Total packets per run before stopping. `0` = unlimited. |
| `PacketGenerator` | `dst_ip` | Destination IP address for generated packets. |
| `PacketGenerator` | `dst_mac` | Destination MAC address for generated packets. |

> **Note:** For `PacketGenerator`, the inter-batch gap is derived from both `pps` and `batch_size` together (`gap = tsc_freq / pps * batch_size`). Both must be updated consistently: setting `pps=16` with `batch_size=256` (default) produces a 16-second gap, not a 1-second gap.

---

### Node Types

#### `BatchRxNode` — Hardware RX source

Receives packets from an AF_XDP socket.

| `args` key | Required | Description |
|------------|----------|-------------|
| `interface` | **yes** | Interface name (must be in `ifaces`). |
| `batch_size` | no | Maximum packets per receive call. |
| `source_type` | no | Source type; `"xsk"` for AF_XDP (default). |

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

| `args` key | Required | Description |
|------------|----------|-------------|
| `interface` | **yes** | Interface name (must be in `ifaces`). |
| `sink_type` | no | Sink type; `"xsk"` for AF_XDP (default). |

---

#### `PacketGenerator` — Synthetic traffic source

Generates packets at a configurable rate. Does not use `queues`.

`args` keys (static — require dataplane restart to change):

| `args` key | Required | Description |
|------------|----------|-------------|
| `umem` | **yes** | UMEM `id` to allocate frames from. |
| `autostart` | no | `"true"` to start generating immediately on startup. |
| `wasm_file_path` | no | Path to a WASM module that fills packet payloads. |
| `no-zerocopy` | no | `"true"` to disable zero-copy for this generator. |

`hot_args` keys (live-updatable without restart — see [Hot Args](#hot-args)):

| `hot_args` key | Required | Description |
|----------------|----------|-------------|
| `pps` | **yes** | Packets per second. Accepts: plain integer (`1000`), decimal with suffix (`2.5M`, `10k`, `1G`), or `"max"`. |
| `batch_size` | no | Packets per generation batch. Default `256`. Must be 1–512. |
| `packet_count` | no | Total packets per run before the generator stops. Same format as `pps`. `0` means unlimited. |
| `dst_ip` | no | Destination IP address for generated packets. |
| `dst_mac` | no | Destination MAC address for generated packets. |

---

#### `WasmEngine` — Full WASM packet processor

Runs a WASM module that processes each incoming packet and routes output.

| `args` key | Required | Description |
|------------|----------|-------------|
| `wasm_file_path` | **yes** | Path to the `.wasm` module. `$NAME` and `${NAME}` environment variables are expanded when the configuration is loaded. The referenced variable must be set. |
| `umem` | **yes** | UMEM `id` frames belong to. For multi-worker pipelines, this may be an array with one value per worker. |

Environment-variable expansion applies to node argument keys ending in
`_file_path` in both `args` and `hot_args`. For example:

```toml
schema_version = 1
[pipelines.example.nodes."pctgen".hot_args]
wasm_file_path = "${HOME}/plugins/filter.wasm"
```

Wabrix substitutes these references directly; it does not run a shell or
perform command substitution, word splitting, or tilde expansion.

`node_data` key/value pairs are passed as initial state to the WASM module.

---

#### `FastParserNode` — Protocol header parser

Parses Ethernet/IP/TCP/UDP headers and annotates frames for downstream nodes.

No required `args`. Takes no `queues`.

---

#### `TelemetryNode` — Packet statistics collector

Classifies and counts packets by a chosen algorithm.

| `args` key | Required | Description |
|------------|----------|-------------|
| `algo` | no | Classification algorithm. `"ethertype"` counts by EtherType (IPv4/IPv6/ARP/Other). |
| `buckets` | no | Number of statistic buckets. |
| `labels` | no | Comma-separated label names for the buckets. |

---

#### `DropNode` — Packet discard sink

Silently drops all received packets. No `args` or `queues`.

---

## [layout] — UI Layout State

Stores frontend node positions. Written and read by the UI; ignored by the dataplane.

Keys are strings of the form `"pipeline_name/node_id"` or infrastructure identifiers like `"worker_0"`, `"umem_0"`, `"xsk_0"`, `"iface_enp2s0f0np0"`.

| Field | Type | Description |
|-------|------|-------------|
| `x` | float | X coordinate in the canvas. |
| `y` | float | Y coordinate in the canvas. |

**Example:**
```toml
schema_version = 1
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
| UMEM `id` | 0–255 |
| `frame_size` | Power of 2, > 0 |
| `partitions` | ≥ 1 |
| `rxq_size` / `txq_size` | Power of 2, > 0 |
| `head_room` | < `frame_size` |
| Frame count | `frame_count` % `partitions` == 0, and `frame_count × frame_size` must be a multiple of the system huge-page size; reserve enough huge pages |
| Worker `core` | < total logical CPUs on the system |
| Node `queues` length | Must equal pipeline `workers` length |
| `pps` format | Integer, decimal, `k`/`m`/`g` suffix, or `"max"` |
| WasmEngine UMEM | All upstream sources must use a UMEM listed in the node binding; arrays map entries to pipeline workers |
| Partition allocation | Total requested across workers ≤ UMEM `partitions` |
