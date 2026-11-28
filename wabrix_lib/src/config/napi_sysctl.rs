//! Temporary system settings used by kernel/NAPI busy polling.

use anyhow::{anyhow, Context, Result};
use log::{info, warn};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::toml_parser::{InterfaceConfig, XskMapping};

const GRO_FLUSH_TIMEOUT: &str = "gro_flush_timeout";
const NAPI_DEFER_HARD_IRQS: &str = "napi_defer_hard_irqs";
const BUSY_POLL_PATH: &str = "/proc/sys/net/core/busy_poll";

struct OriginalValue {
    path: PathBuf,
    value: Vec<u8>,
}

/// Restores the global sysctl and interface values changed by this dataplane run.
pub struct NapiSysctlGuard {
    originals: Vec<OriginalValue>,
}

impl NapiSysctlGuard {
    /// Enable global poll busy polling and apply interface NAPI settings.
    ///
    /// An interface is configured only once, even if it has multiple XSK queues.
    /// Conflicting values on the same interface are rejected before any write.
    /// An already enabled global busy-poll timeout is left unchanged. If disabled,
    /// use the largest socket timeout, rounded up from nanoseconds to microseconds.
    pub fn apply(ifaces: &[InterfaceConfig], mappings: &[XskMapping]) -> Result<Option<Self>> {
        Self::apply_at(
            ifaces,
            mappings,
            Path::new("/sys/class/net"),
            Path::new(BUSY_POLL_PATH),
            |path, value| fs::write(path, value),
        )
    }

    fn apply_at(
        ifaces: &[InterfaceConfig],
        mappings: &[XskMapping],
        sysfs_root: &Path,
        busy_poll_path: &Path,
        mut write: impl FnMut(&Path, &[u8]) -> std::io::Result<()>,
    ) -> Result<Option<Self>> {
        let iface_napi = ifaces
            .iter()
            .map(|iface| (iface.name.as_str(), iface.napi.as_ref()))
            .collect::<BTreeMap<_, _>>();
        let mut requested = BTreeMap::<&str, (u64, u32)>::new();
        let mut busy_poll_us = 1;
        for mapping in mappings
            .iter()
            .filter(|mapping| mapping.poll_mode == "napi_busy_poll")
        {
            busy_poll_us = busy_poll_us.max(mapping.busy_poll_ns.div_ceil(1_000));
            let values = iface_napi
                .get(mapping.iface.as_str())
                .and_then(|napi| *napi)
                .map(|napi| (napi.flush_timeout_ns, napi.defer_irqs))
                .unwrap_or((0, 0));
            if let Some(previous) = requested.insert(mapping.iface.as_str(), values) {
                if previous != values {
                    return Err(anyhow!(
                        "conflicting NAPI sysctl values configured for interface {}",
                        mapping.iface
                    ));
                }
            }
        }

        if requested.is_empty() {
            return Ok(None);
        }

        let mut originals = Vec::with_capacity(requested.len() * 2 + 1);
        let mut updates = Vec::with_capacity(requested.len() * 2 + 1);
        let original = fs::read(busy_poll_path).with_context(|| {
            format!(
                "failed to read original value from {}",
                busy_poll_path.display()
            )
        })?;
        let current_busy_poll_us = std::str::from_utf8(&original)
            .context("net.core.busy_poll is not UTF-8")?
            .trim()
            .parse::<u64>()
            .context("net.core.busy_poll is not a nonnegative integer")?;
        if current_busy_poll_us == 0 {
            originals.push(OriginalValue {
                path: busy_poll_path.to_path_buf(),
                value: original,
            });
            updates.push((busy_poll_path.to_path_buf(), busy_poll_us.to_string()));
        } else {
            info!(
                "Keeping net.core.busy_poll at {} us (already enabled)",
                current_busy_poll_us
            );
        }
        for (iface, (flush_timeout, defer_irqs)) in requested {
            let settings = [
                (GRO_FLUSH_TIMEOUT, flush_timeout.to_string()),
                (NAPI_DEFER_HARD_IRQS, defer_irqs.to_string()),
            ];

            for (parameter, value) in settings {
                let path = sysfs_root.join(iface).join(parameter);
                let original = fs::read(&path).with_context(|| {
                    format!("failed to read original value from {}", path.display())
                })?;
                originals.push(OriginalValue {
                    path: path.clone(),
                    value: original,
                });
                updates.push((path, value));
            }
        }

        let guard = Self { originals };
        for (path, value) in updates {
            if let Err(error) = write(&path, format!("{value}\n").as_bytes()) {
                return Err(error).with_context(|| format!("failed to set {}", path.display()));
            }
            info!("Set {} to {}", path.display(), value);
        }

        Ok(Some(guard))
    }
}

impl Drop for NapiSysctlGuard {
    fn drop(&mut self) {
        for original in self.originals.iter().rev() {
            if let Err(error) = fs::write(&original.path, &original.value) {
                warn!("failed to restore {}: {}", original.path.display(), error);
            } else {
                info!("Restored {}", original.path.display());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT_TEST_ID: AtomicUsize = AtomicUsize::new(0);

    struct Fixture {
        root: PathBuf,
        net: PathBuf,
        busy_poll: PathBuf,
    }

    impl Fixture {
        fn new(global: Option<&str>) -> Self {
            let root = std::env::temp_dir().join(format!(
                "wabrix-napi-sysctl-{}-{}",
                std::process::id(),
                NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&root).unwrap();
            let fixture = Self {
                net: root.join("net"),
                busy_poll: root.join("busy_poll"),
                root,
            };
            if let Some(global) = global {
                fs::write(&fixture.busy_poll, global).unwrap();
            }
            fixture
        }

        fn iface(&self, name: &str) {
            let path = self.net.join(name);
            fs::create_dir_all(&path).unwrap();
            fs::write(path.join(GRO_FLUSH_TIMEOUT), "19\n").unwrap();
            fs::write(path.join(NAPI_DEFER_HARD_IRQS), "3\n").unwrap();
        }

        fn apply(&self, mappings: &[XskMapping]) -> Result<Option<NapiSysctlGuard>> {
            NapiSysctlGuard::apply_at(&[], mappings, &self.net, &self.busy_poll, |path, value| {
                fs::write(path, value)
            })
        }

        fn assert_restored(&self, global: &str, name: &str) {
            assert_eq!(fs::read_to_string(&self.busy_poll).unwrap(), global);
            assert_eq!(
                fs::read_to_string(self.net.join(name).join(GRO_FLUSH_TIMEOUT)).unwrap(),
                "19\n"
            );
            assert_eq!(
                fs::read_to_string(self.net.join(name).join(NAPI_DEFER_HARD_IRQS)).unwrap(),
                "3\n"
            );
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn mapping(iface: &str, mode: &str, busy_poll_ns: u64) -> XskMapping {
        XskMapping {
            iface: iface.into(),
            queues: vec![0],
            umem: 0,
            rxq_size: 1024,
            txq_size: 1024,
            zerocopy: false,
            xdp_mode: "auto".into(),
            poll_mode: mode.into(),
            tx_service: Default::default(),
            tx_inflight_limit: None,
            napi_poll_timeout_ns: 20_000,
            busy_poll_ns,
            busy_poll_budget: 64,
        }
    }

    #[test]
    fn enables_once_with_largest_napi_socket_timeout_and_restores_all_settings() {
        let fixture = Fixture::new(Some("0\n"));
        fixture.iface("test0");
        fixture.iface("test1");
        let ifaces = [toml::from_str::<InterfaceConfig>(
            "name = 'test0'\n[napi]\nflush_timeout_ns = 60000\ndefer_irqs = 256\n",
        )
        .unwrap()];
        let mut mappings = [
            mapping("test0", "napi_busy_poll", 2_001),
            mapping("test1", "napi_busy_poll", 9_001),
            mapping("test0", "napi_busy_poll", 2_001),
            mapping("untouched", "userspace_ring_spin", 1_000_000),
        ];
        mappings[1].tx_service = crate::toml_parser::TxService::Poll;
        let mut writes = Vec::new();
        let guard = NapiSysctlGuard::apply_at(
            &ifaces,
            &mappings,
            &fixture.net,
            &fixture.busy_poll,
            |path, value| {
                writes.push(path.to_path_buf());
                fs::write(path, value)
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(writes.len(), 5); // Global once, two settings per interface.
        assert_eq!(fs::read_to_string(&fixture.busy_poll).unwrap(), "10\n");
        assert_eq!(
            fs::read_to_string(fixture.net.join("test0").join(GRO_FLUSH_TIMEOUT)).unwrap(),
            "60000\n"
        );
        assert_eq!(
            fs::read_to_string(fixture.net.join("test0").join(NAPI_DEFER_HARD_IRQS)).unwrap(),
            "256\n"
        );
        assert_eq!(
            fs::read_to_string(fixture.net.join("test1").join(GRO_FLUSH_TIMEOUT)).unwrap(),
            "0\n"
        );
        drop(guard);
        fixture.assert_restored("0\n", "test0");
        fixture.assert_restored("0\n", "test1");
    }

    #[test]
    fn preserves_an_already_enabled_global_timeout_without_writing_it() {
        let fixture = Fixture::new(Some("50\n"));
        fixture.iface("test0");
        let guard = NapiSysctlGuard::apply_at(
            &[],
            &[mapping("test0", "napi_busy_poll", 100_000)],
            &fixture.net,
            &fixture.busy_poll,
            |path, value| {
                assert_ne!(path, fixture.busy_poll);
                fs::write(path, value)
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(fs::read_to_string(&fixture.busy_poll).unwrap(), "50\n");
        drop(guard);
        fixture.assert_restored("50\n", "test0");
    }

    #[test]
    fn ring_spin_mode_does_not_read_or_write_napi_paths() {
        let fixture = Fixture::new(None);
        assert!(fixture
            .apply(&[mapping("missing", "userspace_ring_spin", 20_000)])
            .unwrap()
            .is_none());
        assert!(!fixture.busy_poll.exists());
        assert!(!fixture.net.exists());
    }

    #[test]
    fn missing_interface_setting_fails_before_changing_the_global() {
        let fixture = Fixture::new(Some("0\n"));
        assert!(fixture
            .apply(&[mapping("missing", "napi_busy_poll", 2_000)])
            .is_err());
        assert_eq!(fs::read_to_string(&fixture.busy_poll).unwrap(), "0\n");
    }

    #[test]
    fn invalid_global_value_fails_without_changing_interface_settings() {
        let fixture = Fixture::new(Some("invalid\n"));
        fixture.iface("test0");
        assert!(fixture
            .apply(&[mapping("test0", "napi_busy_poll", 2_000)])
            .is_err());
        fixture.assert_restored("invalid\n", "test0");
    }

    #[test]
    fn later_write_failure_rolls_back_the_global_and_earlier_interface_writes() {
        let fixture = Fixture::new(Some("0\n"));
        fixture.iface("test0");
        let fail_at = fixture.net.join("test0").join(NAPI_DEFER_HARD_IRQS);
        let mut writes = 0;
        let result = NapiSysctlGuard::apply_at(
            &[],
            &[mapping("test0", "napi_busy_poll", 2_000)],
            &fixture.net,
            &fixture.busy_poll,
            |path, value| {
                writes += 1;
                if path == fail_at {
                    return Err(std::io::Error::other("injected write failure"));
                }
                fs::write(path, value)
            },
        );
        assert!(result.is_err());
        assert_eq!(writes, 3);
        fixture.assert_restored("0\n", "test0");
    }

    #[test]
    fn startup_error_after_apply_restores_previous_values() {
        let fixture = Fixture::new(Some("0\n"));
        fixture.iface("test0");
        let startup = || -> Result<()> {
            let _guard = fixture.apply(&[mapping("test0", "napi_busy_poll", 2_000)])?;
            assert_eq!(fs::read_to_string(&fixture.busy_poll).unwrap(), "2\n");
            Err(anyhow!("simulated later startup error"))
        };
        assert!(startup().is_err());
        fixture.assert_restored("0\n", "test0");
    }
}
