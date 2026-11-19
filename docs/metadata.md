# Packet Metadata

Wabrix currently stores configured packet metadata in a fixed cache inside
`PduCore`. The cache is shared by native pipeline nodes and Wasm nodes, so a
node can write a value and a later node can read it without re-extracting it
from the packet.

This document describes the current cache-only implementation. Metadata
spillover into UMEM is not implemented.

## Cache layout

`SharedPdu` remains 64 bytes and `PduCore` remains 56 bytes. The 18-byte
metadata region starts at byte offset 38 in `PduCore`:

| PduCore offset | Size | Cache field |
| --- | ---: | --- |
| 38–39 | 2 bytes | `valid_mask`, one bit per configured field |
| 40–55 | 16 bytes | Packed metadata payload |

Fields are packed consecutively in the order their keys are first encountered
while Wabrix walks the nodes in a pipeline. There is no padding between fields.
Each distinct key gets one payload range and one validity bit; later nodes that
use the same key share that binding. Multi-byte values are encoded little
endian. Supported field types are `u8`, `u16`, `u32`, and `u64`.

The current limits are 16 distinct keys per pipeline and 16 total payload
bytes. A configuration that exceeds either limit is rejected while loading.
There is no automatic spillover or alternate placement: fields must fit in the
PduCore cache.

The cache accessors check the binding's payload range and validity-bit range.
Writing a field stores its bytes and sets the corresponding validity bit.
Reading returns `None` if the bit is clear, so a valid zero value remains
distinguishable from an unset field.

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
RX timestamp collection must also be enabled on the interface as shown above.
If the RX timestamp is zero, the native writer does not mark the field valid.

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

The value describes the field's type, byte offset within the 16-byte payload,
and bit index in the 16-bit validity mask. For the current `g1w_meta.toml`
layout, the `rx-timestamp` binding is `u64:0:0` and the `bucket` binding is
`u8:8:1`. These positions follow from the fields first encountered in that
pipeline; adding or reordering fields can change later bindings.

The binding is a location descriptor, not the metadata value or its current
validity. A Wasm plugin parses it during `init_data`, then uses the typed packet
API. For example:

```rust
let value = packet.metadata_u8(bucket_binding); // Option<u8>
let wrote_value = packet.set_metadata_u8(bucket_binding, 42);
```

The SDK provides matching read and write methods for `u8`, `u16`, `u32`, and
`u64`. Reads return `None` when the field's validity bit has not been set;
successful writes set that bit. The access role in TOML documents and validates
the pipeline contract, but the plugin must still implement the corresponding
read or write using its binding.

## Current transition from legacy PduCore fields

The 18-byte metadata region is a union of the generic cache view and a
temporary legacy view for flags, timer kind, RX timestamp, and software
timestamp. Those views overlap:

- The validity mask occupies the bytes previously used for legacy flags and
  timer kind.
- Payload bytes 0–7 overlap the legacy RX timestamp. This is why the current
  `rx-timestamp` cache binding reuses payload offset 0.
- Payload byte 8 onward overlaps the legacy software timestamp. In the example,
  writing `bucket` changes the first byte of that legacy timestamp after the
  inspector has used it to calculate delay.

Code that uses the generic cache must not assume overlapping legacy fields
remain unchanged. The cache and legacy views are transitional and are not
independent storage areas.

## Implementation references

- TOML declarations, validation, layout assignment, and startup bindings:
  `wabrix_lib/src/toml_parser.rs`
- Built-in `rx_timestamp` node contract and RX cache write:
  `wabrix_lib/src/nodes.rs`
- Typed cache representation and packet accessors in the sibling SDK:
  `wabrix_api/src/shared_memory.rs` and `wabrix_api/src/packet.rs`
- Wasm `bucket` writer and `U8Counter` reader in the sibling plugins workspace:
  `wabrix_plugins/plugins/inspector_engine/src/lib.rs` and
  `wabrix_plugins/plugins/u8_counter_engine/src/lib.rs`
