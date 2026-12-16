use std::sync::{Arc, Mutex, atomic};

use pyo3::prelude::*;

use crate::{
    events::{Event, Waiter, Waker},
    io::RawFd,
};

//: readiness word layout: | tick: 8 bits | shutdown: 1 bit | readiness: 5 bits |
const READABLE: usize = 0b00_0001;
const WRITABLE: usize = 0b00_0010;
const READ_CLOSED: usize = 0b00_0100;
const WRITE_CLOSED: usize = 0b00_1000;
const ERROR: usize = 0b01_0000;
const SHUTDOWN: usize = 0b10_0000;

const TICK_SHIFT: u32 = 6;
const TICK_MASK: usize = 0xff << TICK_SHIFT;

const READ_ALL: usize = READABLE | READ_CLOSED | ERROR;
const WRITE_ALL: usize = WRITABLE | WRITE_CLOSED | ERROR;

#[inline(always)]
fn tick_of(word: usize) -> u8 {
    ((word & TICK_MASK) >> TICK_SHIFT) as u8
}

/// Whoever waits on one direction: an event that Python code awaits, or the
/// suspension of a coroutine that parked on this socket directly.
pub(crate) enum Wakeup {
    Event(Py<Event>),
    Waker(Waker),
}

#[derive(Default)]
struct Waiters {
    reader: Option<Wakeup>,
    writer: Option<Wakeup>,
}

//: per-fd persistent I/O state. The fd is registered with the poller once for
//  its whole lifetime (edge-triggered, both interests); readiness is cached
//  here and consumed in userspace.
//  Cache-padded to avoid false sharing between entries.
#[repr(align(128))]
pub(crate) struct ScheduledIO {
    #[cfg_attr(windows, allow(dead_code))]
    pub(crate) fd: RawFd,
    /// Position in the runtime's table of live registrations.
    #[cfg_attr(windows, allow(dead_code))]
    pub(crate) slot: atomic::AtomicUsize,
    readiness: atomic::AtomicUsize,
    tick_r: atomic::AtomicU8,
    tick_w: atomic::AtomicU8,
    waiters: Mutex<Waiters>,
}

impl ScheduledIO {
    pub(crate) fn new(fd: RawFd) -> Self {
        Self {
            fd,
            slot: atomic::AtomicUsize::new(0),
            readiness: atomic::AtomicUsize::new(0),
            tick_r: atomic::AtomicU8::new(0),
            tick_w: atomic::AtomicU8::new(0),
            waiters: Mutex::new(Waiters::default()),
        }
    }

    /// Make a released entry ready for another descriptor. Needs exclusive access, which the
    /// runtime only has once nothing else holds the entry.
    pub(crate) fn reset(&mut self, fd: RawFd) {
        self.fd = fd;
        *self.readiness.get_mut() = 0;
        *self.tick_r.get_mut() = 0;
        *self.tick_w.get_mut() = 0;
        *self.waiters.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner) = Waiters::default();
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn is_shutdown(&self) -> bool {
        self.readiness.load(atomic::Ordering::Acquire) & SHUTDOWN != 0
    }

    #[inline(always)]
    fn current_tick(&self) -> u8 {
        tick_of(self.readiness.load(atomic::Ordering::Acquire))
    }

    #[inline]
    fn arm(&self, py: Python, mask: usize) -> PyResult<Option<Py<Event>>> {
        if self.readiness.load(atomic::Ordering::Acquire) & (mask | SHUTDOWN) != 0 {
            return Ok(None);
        }
        let event = Py::new(py, Event::new())?;
        {
            let mut slots = self.waiters.lock().unwrap();
            //: re-check under the lock: the poller sets readiness before
            //  taking this same lock in `wake`, so either we observe the bits
            //  here or `wake` observes our slot
            if self.readiness.load(atomic::Ordering::Acquire) & (mask | SHUTDOWN) != 0 {
                return Ok(None);
            }
            let slot = if mask & READABLE != 0 {
                &mut slots.reader
            } else {
                &mut slots.writer
            };
            *slot = Some(Wakeup::Event(event.clone_ref(py)));
        }

        //: on Windows the polling is one-shot, thus we need to re-register
        #[cfg(windows)]
        crate::get_runtime(py)?
            .get()
            .io_rearm(std::ptr::from_ref(self).expose_provenance());

        Ok(Some(event))
    }

    // NOTE: closed states are cleared as well, since a genuinely closed direction never
    //       returns EWOULDBLOCK (recv gives EOF/reset, send gives EPIPE).
    //       A closed bit observed here is stale — epoll reports EPOLLHUP for fresh
    //       unbound/unconnected sockets, which the eager registration captures —
    //       and any future real close delivers a fresh edge regardless.
    #[inline]
    fn clear(&self, ready: usize, tick: u8) {
        _ = self
            .readiness
            .try_update(atomic::Ordering::AcqRel, atomic::Ordering::Acquire, |curr| {
                if tick_of(curr) != tick {
                    return None;
                }
                Some(curr & !ready)
            });
    }

    //: atomically drain the direction's readiness bits, reporting whether any were set
    fn consume(&self, mask: usize) -> bool {
        self.readiness
            .try_update(atomic::Ordering::AcqRel, atomic::Ordering::Acquire, |curr| {
                if curr & mask == 0 {
                    return None;
                }
                Some(curr & !mask)
            })
            .is_ok()
    }

    // runtime API
    //: must be called before `wake` for the `arm` re-check to be sound
    pub(crate) fn set_readiness(&self, ready: usize) {
        _ = self
            .readiness
            .try_update(atomic::Ordering::AcqRel, atomic::Ordering::Acquire, |curr| {
                let tick = (usize::from(tick_of(curr).wrapping_add(1))) << TICK_SHIFT;
                Some(tick | (curr & !TICK_MASK) | ready)
            });
    }

    pub(crate) fn wake(&self, ready: usize) -> (Option<Wakeup>, Option<Wakeup>) {
        let mut slots = self.waiters.lock().unwrap();
        let reader = if ready & READ_ALL != 0 {
            slots.reader.take()
        } else {
            None
        };
        let writer = if ready & WRITE_ALL != 0 {
            slots.writer.take()
        } else {
            None
        };
        (reader, writer)
    }

    pub(crate) fn shutdown(&self) -> (Option<Wakeup>, Option<Wakeup>) {
        self.readiness.fetch_or(SHUTDOWN, atomic::Ordering::AcqRel);
        self.wake(READ_ALL | WRITE_ALL)
    }

    #[cfg(windows)]
    pub(crate) fn wanted_interest(&self) -> Option<mio::Interest> {
        let slots = self.waiters.lock().unwrap();
        match (slots.reader.is_some(), slots.writer.is_some()) {
            (true, true) => Some(mio::Interest::READABLE | mio::Interest::WRITABLE),
            (true, false) => Some(mio::Interest::READABLE),
            (false, true) => Some(mio::Interest::WRITABLE),
            (false, false) => None,
        }
    }

    // downstream API
    pub(crate) fn arm_r(&self, py: Python, timeout: Option<usize>) -> PyResult<Option<Py<Waiter>>> {
        match self.arm(py, READ_ALL)? {
            Some(event) => Ok(Some(Waiter::from_event(py, event, timeout))),
            None => {
                self.tick_r.store(self.current_tick(), atomic::Ordering::Release);
                Ok(None)
            }
        }
    }

    pub(crate) fn arm_w(&self, py: Python, timeout: Option<usize>) -> PyResult<Option<Py<Waiter>>> {
        match self.arm(py, WRITE_ALL)? {
            Some(event) => Ok(Some(Waiter::from_event(py, event, timeout))),
            None => {
                self.tick_w.store(self.current_tick(), atomic::Ordering::Release);
                Ok(None)
            }
        }
    }

    /// Wait for one direction without an Event. `None` means readiness is cached and the
    /// caller should retry its syscall. The waker is installed when the runtime registers
    /// the returned waiter, and `register_waker` closes the gap since this check.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn arm_direct(self: &Arc<Self>, py: Python, writing: bool) -> Option<Py<Waiter>> {
        let mask = if writing { WRITE_ALL } else { READ_ALL };
        if self.readiness.load(atomic::Ordering::Acquire) & (mask | SHUTDOWN) != 0 {
            let tick = if writing { &self.tick_w } else { &self.tick_r };
            tick.store(self.current_tick(), atomic::Ordering::Release);
            return None;
        }
        Some(Waiter::for_io(py, self.clone(), writing))
    }

    /// Park a suspension on one direction. An edge may have arrived since `arm_direct`:
    /// the poller sets readiness before it looks at the slot, so either we see the bits
    /// here or the poller sees our waker.
    pub(crate) fn register_waker(&self, py: Python, writing: bool, waker: Waker) {
        let mask = if writing { WRITE_ALL } else { READ_ALL };
        let replaced = {
            let mut slots = self.waiters.lock().unwrap();
            if self.readiness.load(atomic::Ordering::Acquire) & (mask | SHUTDOWN) == 0 {
                let slot = if writing { &mut slots.writer } else { &mut slots.reader };
                slot.replace(Wakeup::Waker(waker))
            } else {
                drop(slots);
                waker.wake(py);
                return;
            }
        };
        // A previous waiter that was cancelled may still sit here. Drop it unlocked.
        drop(replaced);
    }

    pub(crate) fn clear_r(&self) {
        self.clear(READ_ALL, self.tick_r.load(atomic::Ordering::Acquire));
    }

    pub(crate) fn clear_w(&self) {
        self.clear(WRITE_ALL, self.tick_w.load(atomic::Ordering::Acquire));
    }

    pub(crate) fn consume_r(&self) -> bool {
        self.consume(READ_ALL)
    }

    /// Drain only the data edge. Close and error bits stay until a syscall reports them.
    pub(crate) fn consume_readable(&self) -> bool {
        self.consume(READABLE)
    }

    pub(crate) fn consume_w(&self) -> bool {
        self.consume(WRITE_ALL)
    }
}

pub(crate) fn readiness_from_event(event: &mio::event::Event) -> usize {
    let mut ready = 0;
    if event.is_readable() {
        ready |= READABLE;
    }
    if event.is_writable() {
        ready |= WRITABLE;
    }
    if event.is_read_closed() {
        ready |= READ_CLOSED;
    }
    if event.is_write_closed() {
        ready |= WRITE_CLOSED;
    }
    if event.is_error() {
        ready |= ERROR;
    }
    ready
}
