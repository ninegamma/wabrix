# Packet Metadata

Wabrix currently stores configured packet metadata in a fixed cache inside
`PduCore`. The cache is shared by native pipeline nodes and Wasm nodes, so a
node can write a value and a later node can read it without re-extracting it
from the packet.

This document describes the current cache-only implementation. Metadata
spillover into UMEM is not implemented.

## Cache layout

`SharedPdu` is 64 bytes and `PduCore` is 56 bytes. The 20-byte metadata region
starts at byte offset 36 in `PduCore`:

| PduCore offset | Size | Cache field |
| --- | ---: | --- |
| 36–37 | 2 bytes | `valid_mask`, one bit per configured field |
| 38–55 | 18 bytes | Packed metadata payload |

The four one-byte fields before the cache are `umem_group_id` at offset 32,
`frame_size_log2` at 33, `worker_id` at 34, and `timer_kind` at 35. The
current UMEM group limit is 128, so all valid group IDs fit in `u8`. `timer_kind`
is separate from the metadata cache and cannot be overwritten by a cache write.

Each distinct key gets one payload range and one validity bit; later nodes that
use the same key share that binding. Validity bits follow first-use order as
Wabrix walks the pipeline. Payload fields are allocated backward from the end
of the payload, in descending type width (`u64`, `u32`, `u16`, `u8`). Each
field's start address is aligned to its type width, using the payload's actual
address in `PduCore`; alignment padding is included in capacity checks. Values
use little-endian encoding. Supported field types are `u8`, `u16`, `u32`, and
`u64`.

The current limits are 16 distinct keys per pipeline and 18 total payload
bytes. A configuration that exceeds either limit is rejected while loading.
There is no automatic spillover or alternate placement: fields must fit in the
PduCore cache.

Rust represents offsets with width-specific types. `MetadataOffsetU8` accepts
payload offsets 0–17, `MetadataOffsetU16` accepts even offsets from 0 to 16 
`MetadataOffsetU32` accepts 2, 6, 10, or 14, and `MetadataOffsetU64` accepts 2
or 10. The multi-byte positions account for the payload's PduCore offset of 38,
so each field starts at an address aligned to its width. Config parsing and Wasm
plugin initialization validate offsets once; packet accessors receive a typed
binding and do not repeat payload-range checks. Aligned multi-byte bindings use
`zerocopy` views, with a byte-based fallback when a cache is accessed outside
its normal PduCore alignment. Writing a field stores its bytes and sets the
corresponding validity bit. Reading returns `None` if the bit is clear, so a
valid zero value remains distinguishable from an unset field.

## TOML declarations

Native metadata is defined by the native node implementation. TOML selects
whether the node uses it; it does not redeclare its type or access role. For
example, `BatchRxNode` provides the `rx-timestamp` field as a `u64`:

```toml
[wabrix]
ifaces = [
  { name = "enp2s0f1np1", rx_timestamp = true },
]

[[pipelines.nodes]]
id = "rx"
type = "BatchRxNode"
args = { interface = "enp2s0f1np1", rx_timestamp = "cache_preferred" }

[[pipelines.nodes]]
id = "inspector"
type = "WasmEngine"
args = { umem = "1", rx_timestamp = "cache_preferred" }
```

For `rx-timestamp`, `BatchRxNode` is the writer and `WasmEngine` is a reader.
Setting `rx_timestamp = true` on the interface requests hardware timestamp
collection. The metadata field is written even when hardware collection is
disabled or no hardware timestamp is returned; in that case, the RX TSC is
used.

Wasm nodes may declare custom fields with `[[pipelines.nodes.metadata]]`:

```toml
[[pipelines.nodes]]
id = "inspector"
type = "WasmEngine"
routes = ["u8_counter", "drop"]
args = { umem = "1", rx_timestamp = "cache_preferred" }

[[pipelines.nodes.metadata]]
key = "bucket"
type = "u8"
access = "write"
cache_preferred = true

[[pipelines.nodes]]
id = "u8_counter"
type = "WasmEngine"
routes = ["drop", "drop"]
args = { umem = "1" }

[pipelines.nodes.node_data]
metadata_key = "bucket"

[[pipelines.nodes.metadata]]
key = "bucket"
type = "u8"
access = "read"
```

`access` accepts `read`, `write`, or `read_write`. Custom declarations are
currently supported only on `WasmEngine` nodes. A field declared for reading
must have a writer somewhere in the same pipeline, and uses of the same key
must agree on type. Duplicate keys within one node and empty keys are errors.
The parser checks that a writer exists in the pipeline; it does not prove that
the writer is upstream of the reader on every route.

`cache_preferred` is retained as a placement hint. In the current prototype,
all metadata is cached in PduCore: writers may omit it or set it to `true`,
`false` is rejected, and read-only declarations must omit it. UMEM spillover is
not available yet.

The [g1w_meta.toml example](../wabrix/examples/g1w_meta.toml) shows the RX
timestamp and `bucket` fields connected to the Wasm `U8Counter` node.

## Wasm binding format and access

Wabrix adds one startup-data key for each metadata field used by a Wasm node:

```text
wabrix.metadata.<key> = "<type>:<byte_offset>:<validity_bit>"
```

The value describes the field's type, byte offset within the 18-byte payload,
and bit index in the 16-bit validity mask. For the current `g1w_meta.toml`
layout, the `rx-timestamp` binding is `u64:10:0` and the `bucket` binding is
`u8:9:1`. The timestamp starts at PduCore offset 48, which is 8-byte aligned.
Validity bits follow first-use order, while payload offsets follow the aligned
size-based layout. The numeric validity index is converted to the closed Rust
`ValidityBit` enum when each binding is created; values outside 0–15 are
rejected during configuration or plugin initialization. Adding fields can
move existing payload bindings.

The binding is a location descriptor, not the metadata value or its current
validity. A Wasm plugin parses it during `init_data`; the type-specific parser
rejects offsets that exceed the payload or violate the alignment rule, then
creates a width-specific binding. The plugin uses that typed binding with the
packet API. For example:

```rust
let value = packet.metadata_u8(bucket_binding); // Option<u8>
let wrote_value = packet.set_metadata_u8(bucket_binding, 42);
```

The SDK provides matching read and write methods for `u8`, `u16`, `u32`, and
`u64`. Reads return `None` when the field's validity bit has not been set;
successful writes set that bit. The access role in TOML documents and validates
the pipeline contract, but the plugin must still implement the corresponding
read or write using its binding.

## PduCore metadata storage

`PduCore.metadata` is the `PduMetadataCache` directly: a 16-bit validity mask
followed by 18 payload bytes, for 20 bytes total at PduCore offset 36.
`PduCore` is 56 bytes, and `SharedPdu` is 64 bytes. Timer kind is stored
separately in `PduCore`.

The built-in `rx-timestamp` value in `g1w_meta.toml` occupies payload bytes
10–17, aligned at PduCore offset 48. The `bucket` byte occupies payload offset
9. Rust and C expose the same cache-only layout and assert its size and
payload offset.

RX timestamps are read and written through the configured metadata binding and
the typed `metadata_u64` packet methods.

## RX timestamp write path

BatchRx writes the timestamp through the generic `u64` metadata setter. The
payload is an 18-byte array in Rust and C, and the validity mask remains at the
same offset. Rust layout assertions retain the payload, PduCore, and
`SharedPdu` size and offset checks.

There is no build feature or alternate cache layout. Build the host and Wasm
components normally from the shared parent directory containing `wabrix/` and
`wabrix_plugins/`:

```bash
(cd wabrix && cargo build --release --features wasm)
(cd wabrix_plugins && cargo build --release --workspace --target wasm32-wasip2)
```

## Implementation references

- TOML declarations, validation, layout assignment, and startup bindings:
  `wabrix_lib/src/toml_parser.rs`
- Built-in `rx_timestamp` node contract and RX cache write:
  `wabrix_lib/src/nodes.rs` and `wabrix_lib/src/xsocket/rx.rs`
- Cache representation and packet accessors in the sibling SDK:
  `wabrix_api/src/shared_memory.rs` and `wabrix_api/src/packet.rs`
- Wasm `bucket` writer and `U8Counter` reader in the sibling plugins workspace:
  `wabrix_plugins/plugins/inspector_engine/src/lib.rs` and
  `wabrix_plugins/plugins/u8_counter_engine/src/lib.rs`
