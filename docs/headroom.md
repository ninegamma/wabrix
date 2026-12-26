# XDP Packet Headroom and UMEM Frame Headroom

`XDP_PACKET_HEADROOM` and UMEM frame headroom refer to reserved memory immediately
before a packet's payload, but they are governed by different layers: the eBPF
program in the kernel and the user-space AF_XDP application.

## XDP_PACKET_HEADROOM (kernel/eBPF perspective)

* A kernel concept describing the space NIC drivers reserve before packet data in
  an XDP buffer (the standard macro is typically 256 bytes).
* It gives an XDP program safe space before packet data for helpers such as
  `bpf_xdp_adjust_head()` when prepending headers.
* It spans from `xdp->data_hard_start` to `xdp->data`.

## UMEM frame headroom (AF_XDP user-space perspective)

* Configured per UMEM as `head_room` in `[wabrix.umem]`, passed to the kernel via
  `xdp_umem_reg` (`setsockopt` with `XDP_UMEM_REG`).
* It reserves bytes at the start of every UMEM frame. User-space code can use this
  space to prepend headers or reserve metadata adjacent to packet data.
* Wabrix validates that `head_room < frame_size`; the default is 128 bytes.

## Intersection in zero-copy mode

In zero-copy AF_XDP, the NIC DMA writes incoming packets directly into UMEM frames
instead of allocating `sk_buff` buffers. The UMEM frame is therefore the packet
buffer seen by both the XDP program and user-space.

| Concept | User | Role in AF_XDP zero-copy |
| --- | --- | --- |
| UMEM headroom | User-space | Physical offset from the UMEM frame start to where packet data begins. |
| XDP headroom | eBPF program | Maps into the UMEM headroom available to the XDP program before packet data. |

The dynamic interaction is:

1. The NIC writes packet data into a UMEM frame at the configured headroom offset.
2. The XDP program sees `xdp->data_hard_start` at the frame start and `xdp->data` at
   the packet payload; the intervening UMEM headroom is available for helpers.
3. If the program calls `bpf_xdp_adjust_head()` to prepend bytes, it consumes part
   of that headroom and the descriptor address moves accordingly.
4. User-space receives the descriptor with its current `addr`, which reflects any
   XDP adjustment.

If UMEM headroom is zero, an attempt to prepend headers with
`bpf_xdp_adjust_head()` fails and drops the packet. Wabrix also needs sufficient
headroom when RX metadata is enabled: the XDP program reserves 8 bytes immediately
before packet data.

## RX metadata headroom

When an interface requests hardware RX timestamps (`rx_timestamp = true`),
Wabrix attempts to load the device-bound `xdp_dispatch` XDP program with
`BPF_F_XDP_DEV_BOUND_ONLY`. The program reserves an 8-byte `struct rx_metadata`
containing a `u64` timestamp immediately before packet data using
`bpf_xdp_adjust_meta(ctx, -8)`, calls `bpf_xdp_metadata_rx_timestamp()`, and then
redirects the packet. If the program cannot reserve the space it returns
`XDP_ABORTED`.

If the driver/kernel cannot load the RX metadata kfunc, Wabrix logs a warning and
loads `xdp_dispatch_fallback`, which redirects without reserving metadata. Startup
also disables `rx_timestamp` for that interface. The RX node checks that the
descriptor address has at least 8 bytes of frame headroom before reading the
hardware timestamp at `addr - 8`; when hardware metadata is unavailable or absent,
it writes the RX TSC timestamp to the configured packet metadata field instead.

## TX metadata is not implemented

Wabrix has no `tx_metadata_len` configuration field and does not set
`XDP_UMEM_TX_METADATA_LEN` during UMEM/socket registration. It does not populate
`struct xsk_tx_metadata` or request hardware TX checksum calculation or timestamp
recording through AF_XDP TX metadata. Consequently, there is no TX metadata block
carved out of UMEM frame headroom in this implementation.

Hardware TX checksum offload is controlled separately through the interface's
`checksum_offload` setting. Interface setup applies
`ethtool -K <interface-or-veth-peer> tx on|off`, defaulting to off when omitted.
This ethtool setting is distinct from per-packet AF_XDP TX metadata; Wabrix does
not attach TX metadata to outgoing frames.
