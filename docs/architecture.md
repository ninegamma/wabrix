# Data Model and Architecture Summary

**Scope:** This document describes the data model, architectural roles, and frame lifecycle of the **Wabrix** Rust workspace — specifically the `wabrix_base` crate (core types: `FrameRegistry`, `SystemBus`, `UmemPartition`, `Pdu`, `RuntimeUmemConfig`) and the `wabrix_lib` crate (socket layer: `XSocket`, `XSocketRx`, `XSocketTx`, `XSocketRegistry`, system builder). The `wabrix_wasm` crate (plugin/WASM runtime) and the `wabrix` binary (CLI entry point) are not covered in detail here.

For the configuration, pipeline, control-plane, and telemetry overview, see [Wabrix Architecture Overview](architecture_overview.md).

**Platform context:** Linux-only, kernel-bypass packet I/O via **AF_XDP**. The application maps shared memory (UMEM) directly with the NIC driver, bypassing the kernel network stack on the fast path. All types described below assume a Linux host with XDP-capable NICs.

## 1. High-Level Data Model: Multi-UMEM Static Partitioning Per Worker

The system implements a **Multi-UMEM Static Partitioning** model over multiple **Shared Global UMEM**. This separates physical memory regions from logical frame ownership by workers, enabling complex pipelines where workers bridge multiple memory domains (NUMA: Non-uniform memory architecture).

* **Global UMEM (UMEM Group):** A single, contiguous region of memory shared by multiple sockets (interfaces/queues) and worker threads.
    * It is logically divided into thousands of fixed-size frames (e.g., 2048 bytes each).
    * The OS sees one large memory map; the application sees discrete `FrameDesc` items.

* **Logical Partitioning:**
    * Each UMEM group is logically divided into N fixed-size partitions at initialization.
    * Each partition is a contiguous range of frames within that UMEM group.
    * Example: UMEM 0 (16k frames) is split into 4 partitions of 4k frames each.
    * Partitions define frame ownership within the shared UMEM region.

* **Static Ownership:** Although the memory is shared, each **worker thread** can be assigned multiple UMEM partitions with fixed frame ownership boundaries.
    * **Multi-Domain Ownership:** A single worker can own partitions in UMEM 0 and in UMEM 1.
    * Example: Worker 0 owns one partition of UMEM 0 and one partition of UMEM 1.
    * This prevents lock contention during allocation, as Worker 0 never competes with Worker 1 for a free frame.
    * **Key Design Principle:** Partitioning is per **worker**, not per core. Multiple workers can run on the same physical core but each owns distinct frame ranges.
    * Note: Although workers own frames of their assigned partitions, frames can still be sent between different workers.

* **Processing Foreign Frames and Returning Ownership:**
    * A worker can process *any* frame it receives from the NIC, even if it doesn't own it.
    * **Rule:** If a worker finishes with a frame it *does not own* (e.g., after a TX completion or a drop), it must "return" it to the original owner via the `SystemBus`.

## 2. Configuration Data Model

To enforce consistency across the shared memory region while allowing hardware flexibility, the configuration is split into two distinct structures.

### A. `RuntimeUmemConfig` (The Physical Layer)
Defines the physical properties of the memory region (runtime-resolved; created from TOML config during system initialization).
* **Key Fields:** `frame_size`, `frame_size_log2`, `head_room`, `frame_count`, `group_id`, `group_start_frame_idx`, `partitions`, `fq_size`, `cq_size`.
* **Constraint:** Every socket/manager in the same UMEM group **must** share an identical `Arc<RuntimeUmemConfig>` instance. This prevents memory corruption (e.g., one socket thinking frames are 2KB while another thinks they are 4KB).

### B. `XdpSocketConfig` (The Hardware Layer)
Defines the specific connection to the network hardware.
* **Key Fields:** `interface` (e.g., "eth0"), `queue_id`, `core_id`, `worker_id`, `rx_queue_size`, `tx_queue_size`, `zerocopy`, `xdp_mode`, `umem_config: Arc<RuntimeUmemConfig>`.
* **Relationship:** Holds an `Arc<RuntimeUmemConfig>` as `umem_config`, linking the hardware queue to the shared memory region it serves.
* **Note:** `core_id` specifies CPU affinity, while `worker_id` identifies the logical worker thread that owns the frame partition.

## 3. Role: `XSocket` (The Operator)

The `XSocket` acts as the **Hardware Interface**. It sits between the Linux Kernel's ring buffers and the application's logic.

* **Primary Responsibility:** Orchestrating the movement of frame addresses between userspace memory and the kernel rings.
* **Key Components:**
    * **The Socket:** Wrapper around the file descriptor (`Fd`).
    * **The Rings:** Handles to socket-bound `RxQueue` and `TxQueue`, plus `FillQueue` and `CompQueue` associated with the UMEM/interface/queue tuple.
    * **The Translator:** Uses a frame token's UMEM group and local index to build UMEM-relative byte offsets for the rings (e.g., `500 * 2048 + 128`). These are not physical addresses.
* **Critical Actions:**
    * **`replenish_fill_queue`:** Pushes available frames from the Registry into the Fill Ring so the NIC has a place to write incoming packets.
    * **`drain_comp_queue`:** Pulls completed TX frames from the Completion Ring and returns them to the Registry (or sends them back to their owner).
    * **`stats`:** Queries the kernel for packet drops and error counters.

## 4. Role: `FrameRegistry` (The Accountant)

The `FrameRegistry` acts as the **Inventory Manager**. It is a container that manages the owned frames across multiple UMEM groups. It tracks which frames are currently free and available.

* **Primary Responsibility:** High-speed, lock-free management of free frames within a worker's partitions.
* **Ownership:** Each worker thread has exactly one `FrameRegistry`. Multiple sockets in the same worker access this shared registry via thread-local storage.
* **Top-level fields:**
    * **`worker_id`:** The owning worker's ID.
    * **`registry_map`:** A `Vec<Option<PartitionData>>` indexed by `umem_group_id`. Each present entry is the per-UMEM allocation context.
    * **`active_umem_ids`:** UMEM groups with a registry entry, used to avoid scanning empty slots.
    * **`return_queue`:** A lock-free bounded `Arc<ArrayQueue<FrameReturnItem>>` (capacity 65536) where other workers push frame lifecycle commands. An item is either a `Single(FrameToken)` or a compact `Batch(FrameTokenBatch)` carrying up to 8 release tokens from one UMEM. The owning worker drains this queue in `process_returns()`.
    * **`pending_return_batch` / `pending_return_batch_offset`:** Remainder of a popped batch when the per-call token budget is reached.
    * **`bus`:** Reference to the `SystemBus`, used for routing returned frames and looking up partition ownership via `bus.partition_directory` and `bus.frame_partition_maps`.
    * **`umem_configs` / `active_umems`:** Per-UMEM runtime configuration and mapped UMEM handles indexed by `umem_group_id`.
    * **`error_count` / `starvation_count`:** Counters for throttled diagnostics.
* **`PartitionData` (per UMEM group, inside `registry_map`):**
    * **`free_stash`:** A `Vec<FrameToken>` acting as a LIFO stack. This is the "hot cache" of frame tokens ready to be used immediately.
    * **`refcounts`:** A `Vec<u16>` tracking per-frame reference counts (for retain/release semantics).
    * **`refcount_start`:** The partition's UMEM-local start index; `local_idx - refcount_start` indexes the compact refcount array.
    * **`reserve`:** Precomputed low-free threshold: one quarter of the partition size, rounded up and capped at 8192.
* **Canonical partition metadata** is stored in `SystemBus.partition_directory: Vec<Option<UmemPartition>>`, indexed by partition ID (capacity `MAX_PARTITIONS = 256`). `PartitionData.refcount_start` also stores the local start needed for compact refcount indexing. `SystemBus.frame_partition_maps` maps UMEM-local indices to their owning partition.
* **Logic:**
    * When a socket needs frames (`alloc`), the Registry pops from `free_stash` in the relevant `PartitionData`.
    * `allocate_batch_into()` returns zero when its stash is empty; it does not drain returns automatically. RX calls `process_returns()` periodically (every 256 receive calls, or when any active partition's free stash falls below its `reserve`). Each call processes at most 512 items and preserves any unfinished batch remainder for the next call.
* **Thread Safety:** The registry itself is NOT wrapped in a Mutex. Instead, it's stored in thread-local storage, ensuring only one thread (the worker) ever accesses it.

## 5. The Frame Lifecycle Loop

1.  **Initialization:** Each worker's `FrameRegistry` starts with all its owned frames (e.g., Worker 0 owns 0-4095) in the `free_stash` of each `PartitionData`.
2.  **Fill (Replenish):** `XSocketRx` accesses the worker's registry via thread-local storage, pops frames from `free_stash`, and writes their UMEM-relative byte addresses (`u64`) to the **Fill Ring**.
3.  **Receive:** The NIC receives a packet, writes data to the frame in UMEM, and the driver moves the descriptor to the **RX Ring**.
4.  **Process:** The worker's application code polls the **RX Ring**, gets the descriptor, and processes the packet data.
5.  **Disposal:**
    * **Path A (TX):** The frame is put onto the **TX Ring**. Once sent, the kernel publishes its address to the **Completion Ring**. `XSocketTx` recovers the frame token and returns it directly to the local registry when owned by its worker, otherwise via `SystemBus` (also used as a fallback if the local registry is unavailable).
    * **Path B (Drop):** The PDU retains its owning worker and UMEM group ID. The host derives the frame index from the descriptor address and reconstructs the registry token when releasing the frame.
        * *If Owned by This Worker:* Returns directly to this worker's registry through thread-local storage when available, with `SystemBus` as fallback.
        * *If Owned by Different Worker:* Sent via `SystemBus` to the owning worker's `return_queue`.

## 6. The Three Layers of Addressing

1. **The Logical Resource Layer (FrameRegistry and SystemBus)**

        Unit: `FrameToken { umem_id: u32, frame_index: u32 }`

        Encoding: UMEM group ID + UMEM-local frame index

        Purpose: Resource tracking. This is what lives in the FrameRegistry's free_stash and SystemBus return queues. A PDU carries its UMEM group ID and derives its frame index from the descriptor address; the host constructs the token from that pair when needed. In single-token queue commands, the high bit of `umem_id` marks retain (clear means release). Batch entries contain release tokens only.

2. **The Transport Layer (The Rings)**

        Unit: UMEM Offset / Descriptor Address (u64)

        Formula: (UMEM-local frame index * Frame_Size) + Headroom

        Purpose: Communication with the Kernel. You write this value into the Fill Ring to tell the NIC "put data here". The Kernel writes this value into the RX Ring to tell you "data arrived here".

        Note: This is strictly an offset relative to the start of the UMEM, not a full pointer.

3. **The Virtual Memory Layer (Data Access)**

        Unit: Virtual Pointer (*mut u8)

        Formula: UMEM_Base_Address + UMEM_Offset

        Purpose: Reading/Writing packet bytes. You use this to cast EthHdr or Ipv4Hdr over the raw memory.



# AF_XDP Architecture: Entity Relationships

This chapter outlines the architectural relationships between Physical Hardware (Interfaces, Cores), Kernel Structures (Queues, Sockets), and User Space Memory Management (UMEM, Partitions).

## 1. Hierarchy Overview

The architecture is best understood as a hierarchy of constraints:

1.  **UMEM Group (Top Level):** Defines the shared memory region.
2.  **Network Interfaces:** Physical devices attached to the host.
3.  **Hardware Queues:** Parallel channels within an Interface.
4.  **XDP Sockets (xsk):** Each socket binds to one interface/queue pair; shared-UMEM sockets may share that pair.
5.  **Cores:** The processing units driving the Sockets.
6.  **Partitions:** Logical frame ranges within a UMEM group, assigned to workers for allocation and frame ownership.

---

## 2. Entity Definitions

### A. The UMEM Group (Shared Packet-Buffer Memory)
* **Role:** The massive, contiguous block of RAM where all packet data lives.
* **Scope:** Shared across multiple sockets, interfaces, and cores.
* **Physicality:** It is a single `mmap`'d region from the OS perspective.
* **Addressing:** AF_XDP descriptors carry UMEM-relative byte offsets; application data access uses the mapped virtual base plus an offset.
* **Key Constraint:** All sockets in a "UMEM Group" must agree on `Frame Size` and `Headroom`.

### B. The Interface (NIC)
* **Role:** The physical hardware (e.g., `eth0`, `eth1`).
* **Queues:** Modern NICs support **RSS (Receive Side Scaling)**, splitting traffic into multiple Hardware Queues (e.g., Queue 0, Queue 1, Queue 2).
* **Isolation:** Interface setup loads a fresh BPF skeleton and XDP program instance per configured interface, so each interface has its own isolated BPF program instance.

### C. The XDP Socket (xsk)
* **Relation:** Each socket binds to one hardware queue on one interface. Multiple shared-UMEM sockets can bind to the same interface/queue pair.
* **Role:** The "Doorbell" to the kernel.
    * **RX Ring:** Kernel tells User: "Packet arrived at Address X".
    * **TX Ring:** User tells Kernel: "Send packet at Address Y".
    * **Fill Ring:** User gives Kernel: "Here are empty frames (Addresses) you can use".
    * **Comp Ring:** Kernel gives User: "I finished sending these frames".
* **Sharing Rule:** Fill/Completion rings are associated with a UMEM + interface + queue tuple. Shared-UMEM sockets using the same tuple share those rings; different tuples have separate rings.

### D. The Core (CPU)
* **Relation:** **1 Worker Thread ↔ 1 Core** (Ideal Performance, via CPU affinity).
* **Role:** Physical CPU core where a worker thread executes.
* **Affinity:** CPU affinity limits where a worker runs. One worker per core is preferred for performance, but several workers can share a core; affinity does not eliminate all context switches.
* **Note:** The relationship is **Worker → Core**, not **Socket → Core**. Multiple sockets can run on the same worker thread.

### E. The UMEM Partition (Logical)
* **Relation:** **1 Partition ↔ 1 Worker Thread**.
* **Role:** A contiguous range of frames within a UMEM group assigned to a specific worker thread.
* **Example:** A UMEM group has 10,000 frames.
    * Worker 0 owns Partition [0 - 4,999].
    * Worker 1 owns Partition [5,000 - 9,999].
* **Purpose:** **Lock-Free Allocation.** Worker 0 can allocate from its partition without locking against Worker 1.
* **Key Point:** Partitioning is per **worker thread**, not per physical core. Two workers pinned to different cores will have separate partitions, even if running the same code.

---

## 3. The Relationship Matrix

| Component A | Component B | Relationship | Description                                                                                               |
| :--- | :--- |:-------------|:----------------------------------------------------------------------------------------------------------|
| **Interface** | **Queues** | 1 : N        | One NIC has multiple queues (RSS).                                                                        |
| **Queue** | **XDP Socket** | 1 : N        | Each socket binds to one interface/queue pair; shared-UMEM sockets can share that pair.                                     |
| **Worker Thread** | **XDP Sockets** | 1 : N        | One worker thread can manage multiple sockets for efficient resource utilization.                         |
| **Worker Thread** | **Core** | N : 1        | Each worker has configured CPU affinity; one worker per core is preferred, but cores may be shared.                                              |
| **Worker Thread** | **Partition** | 1 : M        | Each worker may own partitions from multiple UMEM groups for lock-free allocation.                        |
| **UMEM Group** | **Interfaces** | 1 : N        | One memory region can serve `eth0` and `eth1` simultaneously, allowing Zero-Copy forwarding between them. |
| **UMEM Group** | **Partitions** | 1 : N        | The UMEM region is logically divided into N partitions.                                                   |
| **Partition** | **Frames** | 1 : M        | A partition strictly owns a specific range of UMEM-local frame indices.                                              |

---

## 4. Visualizing the Data Flow

### Scenario: Zero-Copy Forwarding (Router)

**Setup:**
* **UMEM Group:** Shared Memory (Indices 0–8191).
* **Worker 0:** Owns Partition A (Indices 0–4095). Runs on Core 0. Manages `eth0` / Queue 0.
* **Worker 1:** Owns Partition B (Indices 4096–8191). Runs on Core 1. Manages `eth1` / Queue 0.

**The Flow:**
1.  **Alloc:** Worker 0's registry (accessed via thread-local storage) pops `Frame #100` from its stash (Partition A).
2.  **Fill:** Worker 0's `XSocketRx` puts the UMEM byte offset of `Frame #100` into the `eth0` Fill Ring.
3.  **RX:** Packet arrives on `eth0`. Driver puts data in `Frame #100`.
4.  **Process:** Worker 0 reads `Frame #100`. Decides to forward to `eth1`.
5.  **Forward:** A cross-worker pipeline handoff must explicitly transfer the PDU to Worker 1, preserving its frame token and original owner (Worker 0). SystemBus carries frame lifecycle commands, not packet batches. Same-worker forwarding needs no cross-worker handoff.
6.  **TX:** Worker 1's `XSocketTx` puts `Frame #100` onto `eth1` TX Ring. **(Zero Copy: Data never moved)**.
7.  **Completion:** `eth1` finishes sending. the address of `Frame #100` appears in the `eth1` Completion Ring.
8.  **Return:** Worker 1's `XSocketTx` drains Completion Ring. Sees `Frame #100`.
    * *Check:* "Does Worker 1 own #100?" -> No (Worker 1's Partition B starts at 4096).
    * *Action:* Worker 1 sends `Frame #100` back to Worker 0 via SystemBus.

---

## 5. Summary of Your Rust Structs

* **`RuntimeUmemConfig`**: Defines the physical properties of a UMEM group ("the Warehouse"). Created at startup from TOML config; shared via `Arc` among all sockets in the group.
* **`XSocket`**: Represents a socket bound to a hardware queue. It is split into RX and TX halves for independent pipeline access.
* **`XSocketRx`**: RX-only component of a split socket. Accesses the worker's frame registry via thread-local storage.
* **`XSocketTx`**: TX-only component of a split socket. Returns same-owner frames directly through the TLS registry when available and routes other returns through SystemBus. Foreign completion releases are coalesced into per-owner `FrameTokenBatch` items, with a per-token `Single` fallback if a batch push fails. It can allocate replacement frames for cross-UMEM transmission.
* **`FrameRegistry`**: The worker's combined frame inventory. Holds `worker_id`, `registry_map: Vec<Option<PartitionData>>` indexed by UMEM group, `active_umem_ids`, a `return_queue` (`Arc<ArrayQueue<FrameReturnItem>>`), pending batch tracking, a `bus` reference, UMEM configuration and mapping arrays, and diagnostic counters. Stored in thread-local storage — only the owning worker thread accesses it directly.
* **`PartitionData`** *(inside `FrameRegistry.registry_map`)*: Per-UMEM allocation context for one worker. Holds `free_stash: Vec<FrameToken>` (LIFO stack of available frames), `refcounts: Vec<u16>` (per-frame reference tracking), `refcount_start` (the UMEM-local start for compact indexing), and `reserve` (precomputed low-free threshold of one quarter, capped at 8192).
* **`SystemBus`**: The mechanism to satisfy the **Ownership Rule** (returning frames between workers). Holds one `Arc<ArrayQueue<FrameReturnItem>>` per worker (`bus_senders`), a partition-ID-indexed directory of canonical `UmemPartition` values (`partition_directory`), `frame_partition_maps` for ownership lookup, and per-UMEM base addresses (`umem_addr`). Single-token queue commands use the high bit of `FrameToken.umem_id` to mark retain (clear means release); the bit is cleared before registry operations. Batch items carry release tokens only.
* **`UmemPartition`**: Contains `partition_id`, `worker_id`, `umem_group_id`, `start_idx`, `end_idx` (absolute frame range), plus `local_start` and `local_end` (UMEM-relative range) to define frame ownership boundaries and resolve frame-token indices.

---

## 6. Split Socket Architecture: Independent RX and TX Binding

### Problem Statement
An AF_XDP socket has both RX and TX rings. In a pipeline architecture, we need the flexibility to:
* Bind different nodes to the same socket's RX and TX rings independently
* Support bidirectional packet forwarding without queue conflicts
* Avoid mutex contention on the critical data path

**Example Use Case:** Bidirectional bridge between two interfaces
```
Pipeline 1: Interface A (RX) → Interface B (TX)
Pipeline 2: Interface B (RX) → Interface A (TX)
```
Both pipelines need access to the same physical queues but for different operations (RX vs TX).

### Solution: Socket Splitting

When an `XSocket` is added to the `XSocketRegistry`, it is immediately split into two independent components:

#### A. XSocketRx (The Receiver)
**Owns:**
* RX queue (exclusive access)
* Fill queue handle (shared via `Arc<Mutex<_>>`; shared-ring users synchronize access)
* UMEM reference (for data access)
* Partition info (to identify owned frames)

**Accesses via Thread-Local Storage:**
* Worker's `FrameRegistry` (for frame allocation and return processing)

**Responsibilities:**
* Poll RX ring for incoming packets
* Create PDUs from received frames
* Process frame returns from TX via SystemBus (by calling registry's `process_returns()`)
* Replenish fill queue with available frames from the worker's registry

**Key Method:** `receive_into_batch(&mut self, batch, max_count)` polls RX descriptors, resolves their frame tokens and original owners, and appends PDUs to the batch. Return processing is periodic or triggered by low free-frame availability, rather than performed on every call.

#### B. XSocketTx (The Transmitter)
**Owns:**
* TX queue (exclusive access)
* Completion queue handle (shared via `Arc<Mutex<_>>`; shared-ring users synchronize access)
* UMEM reference (for data access)
* Partition info (to determine frame ownership)
* SystemBus reference (for returning frames)

**Registry Access:**
The registry remains owned by the worker, rather than by either socket half. TX accesses it through thread-local storage for same-owner releases and for replacement-frame allocation when a packet originates in another UMEM group. Cross-UMEM transmission copies packet bytes into a frame belonging to the target UMEM; shared-UMEM forwarding can reuse the descriptor.

**Responsibilities:**
* Transmit PDUs from a batch to the TX ring
* Drain the Completion ring and recover frame tokens from completed addresses
* Return same-owner frames directly through the local registry when available
* Route foreign-owner returns (and local fallback returns) through the owner's SystemBus queue

### Frame Flow in Split Socket Model

```mermaid
flowchart LR
    R[Worker-local FrameRegistry] -->|allocate frames| F[Fill ring]
    F -->|NIC receives| RX[RX ring]
    RX --> P[PDU processing]
    P --> TX[TX ring]
    TX --> C[Completion ring]
    P -->|same-owner drop| R
    C -->|same-owner release| R
    P -->|foreign-owner drop| B[SystemBus owner queue]
    C -->|foreign-owner release| B
    B -->|bounded process_returns| O[Owner's FrameRegistry]
```

Local returns also use SystemBus as a fallback if the local registry is unavailable.

### Key Properties

1. **Synchronization:**
   - RX and TX halves bind independently to pipeline nodes
   - Socket ring handles use mutex wrappers, including RX/TX and shared Fill/Completion rings
   - The worker's `FrameRegistry` is accessed through thread-local storage without a registry mutex
   - Both RX and TX may access the local registry

2. **Frame Circulation:**
   - Frames flow from allocation through RX, packet processing, TX, and completion, or return on drop
   - Same-owner releases normally use the local registry; foreign-owner releases use bounded lock-free queues
   - `process_returns()` drains at most 512 return items per call; a popped batch may continue into the next call via its pending remainder
   - Frame availability depends on timely completion, release, and return processing. A full return queue currently logs a leaked frame; the design does not guarantee freedom from starvation

3. **Independent Node Binding:**
   - BatchRxNode can take RX component
   - BatchTxNode can take TX component
   - Same socket serves both nodes independently
   - Enables bidirectional pipelines on same queues

4. **SystemBus Coordination:**
   - One `Arc<ArrayQueue<FrameReturnItem>>` per worker; both senders and the registry share the same Arc
   - Works transparently for same-worker and cross-worker scenarios
   - `FrameToken` carries the UMEM group ID and UMEM-local frame index; for single-token queue commands, the command bit is encoded in the high bit of `umem_id` (0=Release, 1=Retain). Batch entries carry release tokens only.
   - Routes based on worker_id, not core_id

### Registry Behavior

`XSocketRegistry` stores independently takeable RX and TX halves keyed by interface and queue ID. Taking a half consumes that binding while leaving the other half available to another node.

### Example: Bidirectional Bridge Configuration

The following is a schematic configuration excerpt, with omitted fields and routes; it is not a complete TOML configuration.

```toml
schema_version = 1

[wabrix]
# Both interfaces use same queue IDs

[[wabrix.xsk]]
iface = "eth0"
queues = [0, 1]
umem = 0
# Other socket fields omitted.

[[wabrix.xsk]]
iface = "eth1"
queues = [0, 1]
umem = 0
# Other socket fields omitted.

[pipelines."forward"]
workers = [0, 1]
[pipelines."forward".nodes."rx_eth0"]
type = "BatchRxNode"
queues = [0, 1]
[pipelines."forward".nodes."rx_eth0".args]
interface = "eth0"  # Takes RX component

[pipelines."forward".nodes."tx_eth1"]
type = "BatchTxNode"
queues = [0, 1]
[pipelines."forward".nodes."tx_eth1".args]
interface = "eth1"  # Takes TX component

[pipelines."reverse"]
workers = [0, 1]
[pipelines."reverse".nodes."rx_eth1"]
type = "BatchRxNode"
queues = [0, 1]
[pipelines."reverse".nodes."rx_eth1".args]
interface = "eth1"  # Takes RX component

[pipelines."reverse".nodes."tx_eth0"]
type = "BatchTxNode"
queues = [0, 1]
[pipelines."reverse".nodes."tx_eth0".args]
interface = "eth0"  # Takes TX component
```

Both pipelines can coexist because they access different rings of the same sockets.

# Frame Tokens

`FrameToken` is a `#[repr(C)]` pair `{ umem_id: u32, frame_index: u32 }` identifying a frame by UMEM group and UMEM-local frame index. The UMEM group identifies the address space; the frame index identifies a frame inside it. A partition directory resolves the pair to the owning worker and partition metadata.

The token occupies 8 bytes. In single-token SystemBus and registry return queue entries, the high bit of `umem_id` is set for retain and left clear for release. The receiver clears that bit before looking up the UMEM group or updating the registry. Batch entries contain only release tokens and have no command bit. UMEM IDs are constrained to the lower bits (0–127) so this tag is unambiguous.

## 2. Absolute layout positions and frame tokens

During partition construction, the system can assign each UMEM group a range in one absolute frame layout. The `group_start_frame_idx` is the base offset for converting between that layout position and a UMEM-local index. Runtime frame ownership uses frame tokens instead of these absolute positions.

For example, Group 1 may have absolute layout positions `4096..8192`, while its UMEM-local frame indices remain `0..4096`. A frame token for a frame in that group carries the UMEM group ID and UMEM-local frame index, not the absolute layout position.

## 3. Address translation

The socket translates between frame tokens and UMEM-local addresses at the kernel boundary.

### Direction A: Allocation / Fill → Kernel
Resolve an allocated frame token through the partition directory to obtain its UMEM group and UMEM-local frame index. The initial descriptor address is:

```text
address = (u64(local_idx) << frame_size_log2) + headroom
```

Normal TX uses the PDU's existing descriptor address, which may reflect packet-offset adjustments. It does not rebuild that address from the frame token for each send. Cross-UMEM TX allocates a replacement frame in the destination group and copies the packet.

### Direction B: Kernel → Application / Registry
For aligned frames, derive the UMEM-local index from the descriptor address, resolve the corresponding partition, and preserve the resolved original owner when creating a PDU. Completion processing performs the same reverse lookup to recover the token for release.

```text
local_idx = u32(descriptor_address >> frame_size_log2)
resolved = bus.resolve_local_frame_idx(group_id, local_idx)
frame_token = resolved.frame_token
umem_group_id = resolved.umem_group_id
worker_id = resolved.worker_id
```

The WPDU stores `umem_group_id` and `worker_id`; its UMEM-local frame index is derived from `desc_addr` and `frame_size_log2`. The host constructs a `FrameToken` from the UMEM group and frame index for registry and return-queue operations.

The receiving worker is not necessarily the frame owner. Headroom and packet offsets must remain within the frame for this index calculation.

## 4. Detailed Address Calculation: UMEM, XSK, and Address Spaces

* **Frame token:** A system-wide lifecycle identifier containing a UMEM group ID and UMEM-local frame index. In single-token return queue entries, the high bit of the UMEM ID marks retain; it is cleared before registry operations. Batch entries carry releases only.
* **UMEM-local frame index:** An index from zero to `frame_count - 1` within one UMEM group. It is the frame-index field of the token.
* **Descriptor address:** A `u64` byte offset within the UMEM group, used by AF_XDP rings. RX/TX carry `FrameDesc` records; Fill/Completion carry addresses.
* **Virtual data pointer:** The mapped UMEM base plus the packet's descriptor offset.

### Example

For two UMEM groups of 4096 frames each, with frame size 2048 bytes and headroom 256, Group 1 may have `group_start_frame_idx = 4096`. Its local index 4 has absolute layout position 4100, but initial descriptor address `(4 << 11) + 256 = 8448`. Its token is `{ umem_id: 1, frame_index: 4 }`; it does not encode 4100.

### Why Partitioning Does Not Change `group_start_frame_idx`

**Important:** When a UMEM group is partitioned among multiple workers, the `group_start_frame_idx` remains constant for ALL workers sharing that UMEM group.

For example, Group 1 starts at absolute layout position 4096, and its second partition starts at 6144. Absolute position 6148 has UMEM-local index `6148 - 4096 = 2052` and partition-relative offset `6148 - 6144 = 4`. Using the partition start as the group base would incorrectly use local index 4 for the descriptor address.

The canonical partition directory stores both absolute and UMEM-local ranges. `PartitionData.refcount_start` stores the partition's UMEM-local start (2048 in this example) for refcount indexing; it does not replace the group's base.

The partition boundaries control frame **ownership** (which worker can allocate which frames), but do not affect **addressing** (how frames map to UMEM memory).

### Summary Table

| Address Type | Scope | Used By | Range Example (Group 1) | Purpose |
|-------------|-------|---------|-------------------------|---------|
| **Frame token** | System-wide | SystemBus, FrameRegistry | UMEM group ID + local frame index | Unique frame identification |
| **UMEM group + local index** | UMEM-group | WPDU, host PDU lifecycle | Group ID + descriptor-derived index | Reconstruct a frame token and locate its UMEM |
| **Local Index** | UMEM-group | Internal calculations | 0 - 4095 | Index into UMEM frame array |
| **Descriptor Address** | XSK/Kernel | AF_XDP rings | 256 - 8,386,816 (initial offsets with 256-byte headroom) | Byte offset in UMEM region |

**Conversion Rules:**
- `frame_token = FrameToken::new(umem_id, frame_index)`
- `resolved = resolve_frame_token(frame_token, partition_directory)` (finds owner and partition)
- `frame_token = resolve_local_frame_idx(umem_group_id, local_idx).frame_token`
- `descriptor_addr = (local_idx << frame_size_log2) + headroom`
- `local_idx = descriptor_addr >> frame_size_log2` (headroom is within frame bounds)
