# Interface Configuration

Wabrix configures network interfaces from the TOML `[wabrix.ifaces]` and
`[wabrix.xsk]` sections before BPF/XDP attachment and worker startup.

## Configuration sequence

`InterfaceSetup::configure(b_just_check)` runs these steps in order:

1. **Create a veth pair if configured.** For `type = "veth"`, setup runs first.
2. **Check that the interface exists.** Non-veth interfaces must already exist;
   veth interfaces are created by setup.
3. **Configure TX checksum offload.** This step is always applied, even when
   `b_just_check = true`. It runs `ethtool -K <target> tx on|off`, defaulting to
   `off` when `checksum_offload` is omitted. For a veth interface the target is
   the peer; if the veth has a namespace, the command runs through
   `ip netns exec <namespace> ethtool`; otherwise it uses `sudo ethtool`. For a
   non-veth interface the target is the interface itself and the command uses
   `sudo ethtool`.
4. **Bring the interface up.** If `ip link show` already reports `UP`, no change
   is made; otherwise `ip link set <interface> up` is run and the setup waits
   100 ms.
5. **When `b_just_check` is false, apply normal interface settings:**
   * enable promiscuous mode with `ip link set <interface> promisc on`;
   * configure the combined queue count with `ethtool -L` when it differs;
   * configure RX/TX ring sizes with `ethtool -G` when they differ;
   * verify the interface state.
6. **Warn about small ring sizes.** For non-veth interfaces, the current RX/TX
   ring sizes are queried and a warning is printed if either is below 2048. This
   warning runs even if queue/ring configuration was skipped.
7. **Check link carrier.** `/sys/class/net/<interface>/carrier` is polled up to
   30 times at 100 ms intervals (up to 3 seconds). A missing carrier logs a
   warning; setup continues.

The main dataplane startup calls `check_or_configure_interfaces(..., false)`.
The `b_just_check = true` mode performs existence, checksum-offload, bring-up,
ring-size warning, and carrier checks but skips promiscuous mode, queue count,
ring-size configuration, and verification.

## Configuration fields

```toml
schema_version = 1

[wabrix.ifaces."enp114s0f0"]
rxd = 4096
txd = 4096
checksum_offload = false
rx_timestamp = false

[[wabrix.xsk]]
iface = "enp114s0f0"
queues = [0, 1]
umem = 0
rxq_size = 2048
txq_size = 2048
zerocopy = true
```

The interface name is the key in `[wabrix.ifaces."<name>"]`. Interface fields:

* `rxd` — RX descriptor ring size. If both `rxd` and `txd` are omitted, or one is
  omitted, Wabrix queries hardware maximums with `ethtool -g`. A missing value
  falls back to the queried maximum, or `4096` if the query fails.
* `txd` — TX descriptor ring size, using the same query/fallback behavior.
* `irq_core` — explicit CPU core for IRQ affinity.
* `type`, `peer`, `namespace`, `master`, `mac_if`, `ipnet` — veth setup fields.
* `checksum_offload` — TX checksum offload setting applied through `ethtool -K`.
* `rx_timestamp` — request hardware RX timestamps through XDP metadata.
* `napi` — interface-wide NAPI busy-poll settings
  (`flush_timeout_ns`, `defer_irqs`).

The combined queue count configured for an interface is derived from its XSK
mappings, not from an explicit interface field: it is the maximum queue ID in the
interface's XSK `queues` arrays plus one, or `1` if the interface has no mappings.

## Queue and ring configuration

`configure_queues()` reads `ethtool -l` current hardware settings and skips the
change if `Combined` already equals the derived count. Otherwise it runs:

```bash
ethtool -L <interface> combined <count>
```

If the driver rejects the command, Wabrix logs a warning and continues. Queue
configuration is skipped for `type = "veth"`.

`configure_ring_sizes()` reads `ethtool -g` current hardware settings and skips
the change if RX and TX already match. Otherwise it runs:

```bash
ethtool -G <interface> rx <rxd> tx <txd>
```

If the driver rejects the command, Wabrix logs a warning and continues. Ring-size
configuration and verification are skipped for veth interfaces.

`verify()` checks that the interface is `UP` and in `PROMISC` mode, then compares
the current queue count and ring sizes with the configured values, logging warnings
on mismatches. Queue/ring verification is skipped for veth interfaces.

## Veth interfaces

A veth interface requires `peer` and either `namespace` or `master`.

* **Namespace mode:** If the namespace does not exist, Wabrix creates it with
  `ip netns add`; if creation succeeds it records the namespace for cleanup. The
  veth pair is created with `numtxqueues` and `numrxqueues` matching the derived
  queue count, the peer is moved into the namespace, optional MAC (`mac_if`) and IP
  (`ipnet`) settings are applied to the peer, loopback and the peer are brought up,
  and the namespace rollback guard is disarmed.
* **Bridge mode:** The bridge master must already exist. The pair is created with
  the required queue counts, the peer is enslaved to `master`, and the peer is
  brought up.
* **Existing pairs:** An existing pair with the required queue count and (in bridge
  mode) the correct master is reused. A pair with the wrong queue count or master
  is deleted and recreated. In namespace mode, reusing an existing pair still
  refreshes the configured `ipnet` address on the peer.
* Queue count, ring-size configuration, and queue/ring verification are skipped for
  veth interfaces. Veth interfaces are also skipped by the existence pre-check
  because setup creates them.
* Namespaces created by setup are rolled back on setup failure and removed during
  Wabrix cleanup.

## IRQ affinity and NAPI busy polling

After configuring each interface, Wabrix sets IRQ affinity according to this
priority:

1. An explicit `irq_core` always wins and sets affinity to that single core.
2. Otherwise, for interfaces used by a mapping with `poll_mode = "napi_busy_poll"`,
   affinity is set to the interface's serving worker cores. If there are no
   serving worker cores, a warning is logged and IRQ affinity is left untouched.
3. For ring-spin interfaces (the default `poll_mode`), affinity is set to every
   online CPU except all configured worker cores. If that set is empty, a warning
   is logged and IRQ affinity is left untouched.

Affinity-setting failures log a warning and do not abort startup.

When any XSK mapping uses `poll_mode = "napi_busy_poll"`, `NapiSysctlGuard::apply`
temporarily adjusts NAPI settings:

* For each such interface, it writes `/sys/class/net/<interface>/gro_flush_timeout`
  and `napi_defer_hard_irqs` from the interface's `[napi]` settings, defaulting to
  `(0, 0)` when omitted. Each interface is configured once even if multiple XSK
  mappings use it.
* Conflicting NAPI values configured for the same interface across mappings cause
  startup to fail with an error before any write.
* If `/proc/sys/net/core/busy_poll` is zero, it is set to the largest
  `busy_poll_ns` among `napi_busy_poll` mappings, rounded up from nanoseconds to
  microseconds (minimum 1 µs). An already nonzero global value is left unchanged.
* Original values are saved and restored in reverse order when the guard drops,
  which happens on dataplane teardown or startup failure.

Ring-spin-only configurations do not access these sysctls.

## Requirements

Interface configuration requires root privileges or `CAP_NET_ADMIN` for link
changes, namespace operations, and ethtool settings. The main startup sequence
uses system checks, interface configuration, NAPI sysctl setup, BPF setup, XDP
attachment, and then worker startup.

## Troubleshooting

### Interface does not exist

```text
Error: Interface eth0 does not exist
```

Check the interface name with `ip link show` and update the TOML configuration.
Veth interfaces are skipped by this pre-check and created by setup instead.

### Queue configuration failed

```text
WARN: Failed to set queue count on eth0: Operation not supported
```

Some drivers do not support changing queue count at runtime. Configure queues at
driver load time or manually before starting Wabrix:

```bash
sudo ethtool -L eth0 combined 4
```

### Ring size configuration failed

```text
WARN: Failed to set ring sizes on eth0: Operation not supported
```

Some drivers cannot change ring sizes, or the requested size exceeds hardware
limits. Check `ethtool -g eth0` and adjust `rxd`/`txd`, or configure manually:

```bash
sudo ethtool -G eth0 rx 4096 tx 4096
```

### No link detected

```text
WARN: Interface enp114s0f0 has no link (no carrier)
```

The cable may be unplugged or the link may not be established. Wabrix logs the
warning after waiting up to 3 seconds and continues startup.

## Manual configuration

You can pre-configure interfaces manually:

```bash
sudo ip link set enp114s0f0 up
sudo ethtool -L enp114s0f0 combined 4
sudo ethtool -G enp114s0f0 rx 4096 tx 4096
ethtool -l enp114s0f0
ethtool -g enp114s0f0
ip link show enp114s0f0
```

Wabrix still checks existence, applies the configured TX checksum offload through
`ethtool -K` (always, regardless of existing settings), brings the interface up,
enables promiscuous mode when `b_just_check` is false, and verifies the resulting
state. It skips `ethtool -L` and `ethtool -G` only when the current queue count and
ring sizes already match the configuration.
