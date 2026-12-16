mod py;
pub(crate) mod schedule;
#[cfg(feature = "iotrace")]
pub(crate) mod trace;
#[cfg(unix)]
pub(crate) mod table;

#[cfg(unix)]
pub(crate) type RawFd = std::os::fd::RawFd;
#[cfg(windows)]
pub(crate) type RawFd = std::os::windows::io::RawSocket;

// NOTE: I/O tokens are the exposed addresses of the `Arc<T>` entries, where T
//       is 128-byte aligned, so no address can collide with these
pub(crate) const TOKEN_WAKER: usize = 0;
pub(crate) const TOKEN_SIGNALS: usize = 1;

pub(crate) use py::init_pymodule;

//: records one event of an entry in the `iotrace` ring, and nothing without the feature
#[cfg(feature = "iotrace")]
macro_rules! iotrace {
    ($kind:ident, $entry:expr, $extra:expr) => {{
        let entry: &$crate::io::schedule::ScheduledIO = $entry;
        $crate::io::trace::record(
            $crate::io::trace::$kind,
            i64::from(entry.fd as i32),
            std::ptr::from_ref(entry).addr(),
            entry.generation,
            ($extra) as u64,
        )
    }};
    ($kind:ident) => {
        $crate::io::trace::record($crate::io::trace::$kind, 0, 0, 0, 0)
    };
}
#[cfg(not(feature = "iotrace"))]
macro_rules! iotrace {
    ($kind:ident, $entry:expr, $extra:expr) => {};
    ($kind:ident) => {};
}
pub(crate) use iotrace;
