# Packet Metadata

`PduCore` stores fixed frame metadata and a configurable packet metadata payload:

- **`PduPackedMetadata`** is a fixed set of four core-owned values used to
  describe the frame and its processing context.
- **`metadata`** is a 20-byte payload that nodes use to pass values such as the
  RX timestamp or an inspector's bucket ID through a pipeline.

The payload is an array directly in `PduCore`; there is no additional wrapper
struct around it.

## PduCore layout

`PduCore` is 56 bytes. Each `SharedPdu` is 64 bytes and begins on a 64-byte
boundary.

| PduCore offset | Size | Field |
| --- | ---: | --- |
| 0–15 | 16 bytes | Parsed `HeaderStack` |
| 16–23 | 8 bytes | `desc_addr`, the UMEM-relative packet-data offset |
| 24–27 | 4 bytes | `desc_len`, the packet-data length |
| 28–31 | 4 bytes | `desc_options`, the AF_XDP descriptor options |
| 32–35 | 4 bytes | `packed_metadata`, the `PduPackedMetadata` values |
| 36–55 | 20 bytes | `metadata`, the configurable packet metadata payload |

Rust and C use matching layouts and compile-time assertions for these sizes and
offsets. The shared-memory ABI version is 3.

## PduPackedMetadata

`PduCore` stores these four fixed values together in the `packed_metadata: u32`
field. The low byte comes first:

| Bits | Value | Meaning |
| --- | --- | --- |
| 0–7 | `umem_group_id` | UMEM group containing the frame |
| 8–15 | `frame_size_log2` | Base-2 logarithm of the frame size |
| 16–23 | `worker_id` | Worker that owns the frame |
| 24–31 | `timer_kind` | Timer or control-frame classification |

`PduPackedMetadata` is the decoded Rust view of that word. The combined
`PduCore::get_packed_metadata()` accessor reads all four values at once.
`PduCore::set_packed_metadata()` accepts one `Option<u8>` per value in the same
order. `None` preserves the current byte; `Some(0)` explicitly sets it to zero.
Individual getters and setters are also available for code that uses only one
value. The current UMEM group limit is 128, so valid group IDs fit in `u8`.

`timer_kind` is part of `PduPackedMetadata`, outside the configurable metadata
payload. A payload write cannot overwrite it.

## Configurable metadata payload

Nodes use `PduCore.metadata` to pass configured values between pipeline stages.
For example, `BatchRxNode` writes the RX timestamp and a Wasm inspector can read
it later without extracting it from the packet again. Metadata spillover into
UMEM is not implemented; configured fields must fit in the payload.

### Cache layout and field allocation

`PduCore.metadata` is a 20-byte array at byte offset 36:

| PduCore offset | Size | Cache field |
| --- | ---: | --- |
| 36–55 | 20 bytes | Packed field values |

Each distinct key gets one payload range. Nodes that use the same key share
that binding. Payload fields are allocated backward from the end of the payload
in descending type width (`u64`, `u32`, `u16`, `u8`). Each field's start
address is aligned to its type width using the payload's actual address in
`PduCore`; alignment padding counts toward capacity. Values use little-endian
encoding. Supported types are `u8`, `u16`, `u32`, and `u64`.

The cache holds 20 payload bytes. Configuration is rejected when the aligned
fields do not fit. Rust uses width-specific offset types: `MetadataOffsetU8`
accepts payload offsets 0–19, `MetadataOffsetU16` accepts even offsets from 0
to 18, `MetadataOffsetU32` accepts 0, 4, 8, 12, or 16, and `MetadataOffsetU64`
accepts 4 or 12. These positions account for the payload's PduCore offset of
36, so multi-byte fields are aligned in memory.

Config parsing and Wasm plugin initialization validate offsets once. Packet
accessors receive a typed binding and do not repeat payload-range checks.
Reads return the configured primitive value directly, and writes replace that
field's bytes. A producer writes either its value or its agreed sentinel for
every packet before a consumer reads it. Sentinel meanings belong to the
metadata key and are shared by its producer and consumers; the cache does not
reserve a special value.

### TOML declarations

Native metadata is defined by the native node implementation. TOML selects
whether the node uses it; it does not redeclare the type or access role. For
example, `BatchRxNode` provides `rx-timestamp` as a `u64`:

```toml
schema_version = 1

[wabrix]

[wabrix.ifaces."enp2s0f1np1"]
rx_timestamp = true

[pipelines.metadata_demo]
workers = [0]
[pipelines.metadata_demo.nodes."rx"]
type = "BatchRxNode"
[pipelines.metadata_demo.nodes."rx".args]
interface = "enp2s0f1np1"
rx_timestamp = "cache_preferred"

[pipelines.metadata_demo.nodes."inspector"]
type = "WasmEngine"
[pipelines.metadata_demo.nodes."inspector".args]
umem = 1
rx_timestamp = "cache_preferred"
```

For this field, `BatchRxNode` is the writer and `WasmEngine` is a reader.
Setting `rx_timestamp = true` on the interface requests hardware timestamp
collection. The node still writes the metadata when hardware collection is
disabled or no hardware timestamp is returned; it uses the RX TSC timestamp in
that case.

Wasm nodes may declare custom fields with
`[pipelines.<name>.nodes.<node_id>.metadata.<key>]`. The metadata key is the
table key, so it is not repeated inside the declaration:

```toml
schema_version = 1
[wabrix]
[pipelines.metadata_demo]
workers = [0]
[pipelines.metadata_demo.nodes."inspector"]
type = "WasmEngine"
routes = ["u8_counter", "drop"]
[pipelines.metadata_demo.nodes."inspector".args]
umem = 1
rx_timestamp = "cache_preferred"

[pipelines.metadata_demo.nodes."inspector".metadata."bucket"]
type = "u8"
access = "write"
cache_preferred = true

[pipelines.metadata_demo.nodes."u8_counter"]
type = "WasmEngine"
routes = ["drop", "drop"]
[pipelines.metadata_demo.nodes."u8_counter".args]
umem = 1

[pipelines.metadata_demo.nodes."u8_counter".node_data]
metadata_key = "bucket"

[pipelines.metadata_demo.nodes."u8_counter".metadata."bucket"]
type = "u8"
access = "read"
```


`access` accepts `read`, `write`, or `read_write`. Custom declarations are
currently supported only on `WasmEngine` nodes. A field declared for reading
must have an earlier writer in the same pipeline, and uses of the same key
must agree on type. Duplicate keys within one node and empty keys are errors.
The parser checks declaration order but does not prove that the writer executes
on every route. The producer must write a value or the agreed sentinel for every
packet before a consumer reads it.

`cache_preferred` is a placement hint. Currently, all configurable metadata
values are stored in `PduCore.metadata`: writers may omit it or set it to
`true`, `false` is rejected, and read-only declarations must omit it.

The [g1w_meta.toml example](../wabrix/examples/g1w_meta.toml) shows the RX
timestamp and `bucket` fields connected to the Wasm `U8Counter` node. The
inspector writes bucket values 0–100 for samples and 255 when no sample is
available; `U8Counter` counts 255 as `value_255`.

### Wasm bindings and access

Wabrix adds one startup-data key for each metadata field used by a Wasm node:

```text
wabrix.metadata.<key> = "<type>:<byte_offset>"
```

The value describes the field type and its byte offset in the 20-byte payload.
For the current `g1w_meta.toml` layout, `rx-timestamp` is `u64:12` and
`bucket` is `u8:11`. The timestamp starts at PduCore offset 48, which is
8-byte aligned. Payload offsets follow the aligned size-based layout. Adding
fields can move existing payload bindings.

The binding describes a field's type and location, not its value.
A Wasm plugin parses it during `init_data`; the type-specific parser rejects
out-of-range or misaligned offsets and creates a width-specific binding. The
plugin then uses that binding with the packet API:

```rust
let value = packet.metadata_u8(bucket_binding); // u8
packet.set_metadata_u8(bucket_binding, 42);
```

`PduCore` provides `get_metadata_u8/u16/u32/u64` and
`set_metadata_u8/u16/u32/u64` methods. The `Packet` API exposes corresponding
metadata methods to Wasm plugins. Reads return the field's primitive value
directly, and writes return no status. The access role in TOML documents and
validates the pipeline contract, but the plugin must still implement the
corresponding read or write using its binding. If a key has an invalid or
unavailable state, its producer and consumers must agree on a sentinel value
for that key.

### RX timestamp write path

`BatchRxNode` writes the timestamp through `PduCore::set_metadata_u64`. It
stores the hardware timestamp when available and otherwise stores the RX TSC
timestamp. Wasm nodes read it through their configured binding and the typed
`Packet::metadata_u64` method.

## Implementation references

- TOML declarations, validation, layout assignment, and startup bindings:
  `wabrix_lib/src/toml_parser.rs`
- Built-in `rx_timestamp` node contract and RX cache write:
  `wabrix_lib/src/nodes.rs` and `wabrix_lib/src/xsocket/rx.rs`
- Typed metadata bindings in the sibling SDK are in
  `wabrix_api/src/metadata.rs`; the `PduCore` layout and metadata accessors are
  in `wabrix_api/src/shared_memory.rs` and `wabrix_api/src/wpdu_impl.rs`, while
  Wasm packet accessors are in `wabrix_api/src/packet.rs`
- Wasm `bucket` writer and `U8Counter` reader in the sibling plugins workspace:
  `wabrix_plugins/plugins/inspector_engine/src/lib.rs` and
  `wabrix_plugins/plugins/u8_counter_engine/src/lib.rs`
