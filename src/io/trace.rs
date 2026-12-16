//! Event ring for the readiness table, compiled in with the `iotrace` feature.
//! Every record is a handful of relaxed stores, so tracing does not change the timing much.
use std::sync::atomic::{AtomicU64, Ordering};

use pyo3::prelude::*;

const CAP: usize = 1 << 17;

pub(crate) const REGISTER: u64 = 1;
pub(crate) const DEREGISTER: u64 = 2;
pub(crate) const SHUTDOWN_DEREG: u64 = 3;
pub(crate) const SHUTDOWN_CLEANUP: u64 = 4;
pub(crate) const SET_READY: u64 = 5;
pub(crate) const STALE_EVENT: u64 = 6;
pub(crate) const ARM_SHUT: u64 = 7;
pub(crate) const RELEASE: u64 = 8;
pub(crate) const RUN_START: u64 = 10;
pub(crate) const TEARDOWN: u64 = 11;
pub(crate) const CLEANUP_DONE: u64 = 12;
pub(crate) const WORKERS_STOPPED: u64 = 13;
pub(crate) const DEREG_MISS: u64 = 15;
pub(crate) const REGISTER_FAIL: u64 = 17;
pub(crate) const CLEAR_OK: u64 = 18;
pub(crate) const CLEAR_SKIP: u64 = 19;
pub(crate) const ARM_NONE: u64 = 20;

struct Slot([AtomicU64; 7]);

#[allow(clippy::declare_interior_mutable_const)]
const EMPTY: Slot = Slot([const { AtomicU64::new(0) }; 7]);
static RING: [Slot; CAP] = [EMPTY; CAP];
static NEXT: AtomicU64 = AtomicU64::new(1);

fn now_ns() -> u64 {
    use std::sync::OnceLock;
    static EPOCH: OnceLock<std::time::Instant> = OnceLock::new();
    u64::try_from(EPOCH.get_or_init(std::time::Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[allow(clippy::cast_sign_loss)]
fn tid() -> u64 {
    #[cfg(target_os = "linux")]
    {
        (unsafe { libc::gettid() }) as u64
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

pub(crate) fn record(kind: u64, fd: i64, entry: usize, generation: u64, extra: u64) {
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    let slot = &RING[(seq as usize) % CAP].0;
    slot[0].store(0, Ordering::Release);
    slot[1].store(now_ns(), Ordering::Relaxed);
    slot[2].store(tid() << 8 | kind, Ordering::Relaxed);
    #[allow(clippy::cast_sign_loss)]
    slot[3].store(fd as u64, Ordering::Relaxed);
    slot[4].store(entry as u64, Ordering::Relaxed);
    slot[5].store(generation, Ordering::Relaxed);
    slot[6].store(extra, Ordering::Relaxed);
    slot[0].store(seq, Ordering::Release);
}

#[pyfunction]
pub(crate) fn iotrace_dump(limit: usize) -> Vec<(u64, u64, u64, u64, i64, u64, u64, u64)> {
    let end = NEXT.load(Ordering::Acquire);
    let start = end.saturating_sub(limit.min(CAP) as u64).max(1);
    let mut out = Vec::new();
    for seq in start..end {
        let slot = &RING[(seq as usize) % CAP].0;
        if slot[0].load(Ordering::Acquire) != seq {
            continue;
        }
        let word = slot[2].load(Ordering::Relaxed);
        #[allow(clippy::cast_possible_wrap)]
        out.push((
            seq,
            slot[1].load(Ordering::Relaxed),
            word >> 8,
            word & 0xff,
            slot[3].load(Ordering::Relaxed) as i64,
            slot[4].load(Ordering::Relaxed),
            slot[5].load(Ordering::Relaxed),
            slot[6].load(Ordering::Relaxed),
        ));
    }
    out
}

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    module.add_function(pyo3::wrap_pyfunction!(iotrace_dump, module)?)?;
    Ok(())
}
