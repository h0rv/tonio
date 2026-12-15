//! Experimental one-owner completion transport. The owner submits socket I/O
//! in batches and waits for ring readability using the ordinary TonIO poller.
use std::{
    cell::UnsafeCell,
    collections::HashMap,
    io,
    os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU16, Ordering},
    },
    thread::{self, ThreadId},
};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use pyo3::{
    exceptions::PyRuntimeError,
    prelude::*,
    types::{PyBytes, PyList},
};

const COUNT: usize = 2048;
const SIZE: usize = 2048;
const GROUP: u16 = 1;

// Linux struct io_uring_buf. The kernel reads the producer tail from the
// reserved field of slot zero. Repopulating slot zero must not overwrite it.
#[repr(C)]
#[derive(Default)]
struct Slot {
    addr: UnsafeCell<u64>,
    len: UnsafeCell<u32>,
    bid: UnsafeCell<u16>,
    tail: AtomicU16,
}
const _: () = assert!(size_of::<Slot>() == 16 && COUNT.is_power_of_two());

#[repr(C, align(65536))]
struct Table([Slot; COUNT]);

struct Pool {
    table: Box<Table>,
    pages: Box<[UnsafeCell<[u8; SIZE]>]>,
    tail: u16,
}

impl Pool {
    fn new(ring: &IoUring) -> io::Result<Self> {
        let mut pool = Self {
            table: Box::new(Table(std::array::from_fn(|_| Slot::default()))),
            pages: (0..COUNT).map(|_| UnsafeCell::new([0; SIZE])).collect(),
            tail: 0,
        };
        let addr = pool.table.0.as_ptr() as u64;
        // SAFETY: page-aligned table and buffers are stable heap allocations.
        // State::shutdown cancels all requests and unregisters before release.
        let registered = unsafe {
            ring.submitter()
                .register_buf_ring_with_flags(addr, COUNT as u16, GROUP, 0)
        };
        if let Err(err) = registered {
            pool.ubuntu_compat(ring, true, err)?;
        }
        for id in 0..COUNT as u16 {
            pool.recycle(id);
        }
        Ok(pool)
    }

    fn ubuntu_compat(&self, ring: &IoUring, register: bool, err: io::Error) -> io::Result<()> {
        // Ubuntu 6.8 backport regression (Launchpad #2162843). Limit the
        // alternate ABI to affected Ubuntu kernels, never permission errors.
        if err.raw_os_error() != Some(libc::EINVAL)
            || !std::fs::read_to_string("/proc/version")
                .is_ok_and(|v| v.starts_with("Linux version 6.8.0-") && v.contains("Ubuntu"))
        {
            return Err(err);
        }
        #[repr(C)]
        struct BufReg {
            addr: u64,
            count: u32,
            group: u16,
            flags: u16,
            reserved: [u64; 3],
        }
        const REGISTER_PBUF_RING: libc::c_uint = 22;
        const UNREGISTER_PBUF_RING: libc::c_uint = 23;
        let op = if register {
            REGISTER_PBUF_RING
        } else {
            UNREGISTER_PBUF_RING
        };
        let reg = BufReg {
            addr: if register { self.table.0.as_ptr() as u64 } else { 0 },
            count: if register { COUNT as u32 } else { 0 },
            group: GROUP,
            flags: 0,
            reserved: [1, 0, 0],
        };
        // SAFETY: same lifetime as above. The kernel copies the registration
        // struct synchronously; only the table itself remains registered.
        let rc = unsafe { libc::syscall(libc::SYS_io_uring_register, ring.as_raw_fd(), op, &reg, 1u32) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn recycle(&mut self, id: u16) {
        let slot = &self.table.0[self.tail as usize & (COUNT - 1)];
        // SAFETY: this slot has been consumed. We are the sole producer, and
        // publish only after initializing the three fields. Never write tail
        // non-atomically, including when cycling through slot zero.
        unsafe {
            *slot.addr.get() = self.pages[id as usize].get() as u64;
            *slot.len.get() = SIZE as u32;
            *slot.bid.get() = id;
        }
        self.tail = self.tail.wrapping_add(1);
        self.table.0[0].tail.store(self.tail, Ordering::Release);
    }

    fn take<'py>(&mut self, py: Python<'py>, id: u16, n: usize) -> io::Result<Bound<'py, PyBytes>> {
        if n > SIZE || id as usize >= COUNT {
            return Err(io::Error::other("invalid io_uring receive completion"));
        }
        // SAFETY: a buffer-select CQE transfers this buffer back to the owner.
        // PyBytes copies before the slot is returned to the kernel.
        let page = unsafe { &*self.pages[id as usize].get() };
        let bytes = PyBytes::new(py, &page[..n]);
        self.recycle(id);
        Ok(bytes)
    }
}

enum Request {
    Accept,
    Receive,
    // Immutable bytes remain alive until the terminal send completion, even
    // if the Python coroutine has already returned or been cancelled.
    Send { _keepalive: Py<PyBytes> },
}

struct State {
    ring: IoUring,
    pool: Pool,
    active: HashMap<u64, Request>,
    next_id: u64,
}

impl State {
    fn new() -> io::Result<Self> {
        let ring = IoUring::builder().setup_cqsize(8192).build(1024)?;
        if !ring.params().is_feature_nodrop() {
            return Err(io::Error::other("transport requires IORING_FEAT_NODROP"));
        }
        let pool = Pool::new(&ring)?;
        Ok(Self {
            ring,
            pool,
            active: HashMap::new(),
            next_id: 1,
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        loop {
            let queue = self.ring.submission();
            let done = queue.is_empty() && !queue.cq_overflow();
            drop(queue);
            if done {
                return Ok(());
            }
            match self.ring.submit() {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
                Ok(_) if self.ring.submission().is_empty() => return Ok(()),
                Ok(0) => return Err(io::Error::other("io_uring failed to consume submissions")),
                Ok(_) => (),
            }
        }
    }

    fn push(&mut self, entry: squeue::Entry) -> io::Result<()> {
        if self.ring.submission().is_full() {
            self.flush()?;
        }
        // SAFETY: the only pointer-bearing entries are sends. The active map
        // owns the bytes through completion. No SQPOLL or other submitter.
        unsafe { self.ring.submission().push(&entry) }.map_err(io::Error::other)
    }

    fn queue(&mut self, req: Request, entry: squeue::Entry) -> io::Result<u64> {
        let id = self.next_id;
        self.next_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("io_uring IDs exhausted"))?;
        self.push(entry.user_data(id))?;
        self.active.insert(id, req);
        Ok(id)
    }

    fn drain<'py>(&mut self, py: Python<'py>, limit: usize) -> PyResult<Bound<'py, PyList>> {
        let list = PyList::empty(py);
        let mut accepted = Vec::new();
        let mut count = 0;
        while count < limit {
            let mut cq = self.ring.completion();
            for c in cq.by_ref() {
                let id = c.user_data();
                let result = c.result();
                if id == 0 {
                    if result < 0 && ![-libc::ENOENT, -libc::EALREADY].contains(&result) {
                        return Err(io::Error::from_raw_os_error(-result).into());
                    }
                    continue;
                }
                let more = cqueue::more(c.flags());
                let req = self
                    .active
                    .get(&id)
                    .ok_or_else(|| io::Error::other("unknown io_uring completion"))?;
                let mut data = None;
                match req {
                    Request::Accept if result >= 0 => {
                        // SAFETY: each successful accept installs one new fd.
                        // Retain ownership until the entire list is built.
                        accepted.push(unsafe { OwnedFd::from_raw_fd(result) });
                    }
                    Request::Receive => {
                        if let Some(bid) = cqueue::buffer_select(c.flags()) {
                            data = Some(self.pool.take(py, bid, result.max(0) as usize)?);
                        } else if result > 0 {
                            return Err(io::Error::other("receive missing selected buffer").into());
                        }
                    }
                    _ => (),
                }
                if !more {
                    self.active.remove(&id);
                }
                list.append((id, result, data, more))?;
                count += 1;
                if count == limit {
                    break;
                }
            }
            drop(cq);
            if count == limit || !self.ring.submission().cq_overflow() {
                break;
            }
            self.flush()?;
        }
        for fd in accepted {
            let _ = fd.into_raw_fd();
        }
        Ok(list)
    }

    fn shutdown(&mut self) -> io::Result<()> {
        self.flush()?;
        if !self.active.is_empty() {
            let all = types::CancelBuilder::any().all();
            match self.ring.submitter().register_sync_cancel(None, all) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => (),
                other => other?,
            }
            while !self.active.is_empty() {
                match self.ring.submit_and_wait(1) {
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    other => {
                        other?;
                    }
                }
                for c in self.ring.completion() {
                    let id = c.user_data();
                    if c.result() >= 0 && matches!(self.active.get(&id), Some(Request::Accept)) {
                        // SAFETY: success raced shutdown; Python never saw it.
                        drop(unsafe { OwnedFd::from_raw_fd(c.result()) });
                    }
                    if !cqueue::more(c.flags()) {
                        self.active.remove(&id);
                    }
                }
            }
        }
        self.ring
            .submitter()
            .unregister_buf_ring(GROUP)
            .or_else(|err| self.pool.ubuntu_compat(&self.ring, false, err))
    }

    fn close(mut self) -> io::Result<()> {
        if let Err(err) = self.shutdown() {
            // Never free storage the kernel might still touch. A failed
            // shutdown is fatal to this transport. Drop the ring fd but keep
            // outstanding buffers alive if cancellation could not be proven.
            std::mem::forget(self.active);
            std::mem::forget(self.pool);
            return Err(err);
        }
        Ok(())
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct UringTransport {
    owner: ThreadId,
    inner: Mutex<Option<State>>,
}

impl UringTransport {
    fn lock(&self) -> PyResult<MutexGuard<'_, Option<State>>> {
        if thread::current().id() != self.owner {
            return Err(PyRuntimeError::new_err("io_uring transport requires one worker"));
        }
        self.inner
            .try_lock()
            .map_err(|_| PyRuntimeError::new_err("recursive io_uring operation"))
    }

    fn with<T>(&self, f: impl FnOnce(&mut State) -> io::Result<T>) -> PyResult<T> {
        let mut guard = self.lock()?;
        Ok(f(guard
            .as_mut()
            .ok_or_else(|| PyRuntimeError::new_err("closed transport"))?)?)
    }
}

#[pymethods]
impl UringTransport {
    #[new]
    fn new() -> PyResult<Self> {
        Ok(Self {
            owner: thread::current().id(),
            inner: Mutex::new(Some(State::new()?)),
        })
    }
    fn fileno(&self) -> PyResult<i32> {
        self.with(|state| Ok(state.ring.as_raw_fd()))
    }
    fn listen(&self, fd: i32) -> PyResult<u64> {
        let entry = opcode::AcceptMulti::new(types::Fd(fd))
            .flags(libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK)
            .build();
        self.with(|state| state.queue(Request::Accept, entry))
    }
    fn receive(&self, fd: i32) -> PyResult<u64> {
        let entry = opcode::RecvMulti::new(types::Fd(fd), GROUP).build();
        self.with(|state| state.queue(Request::Receive, entry))
    }
    fn send(&self, fd: i32, data: Bound<'_, PyBytes>) -> PyResult<u64> {
        let bytes = data.as_bytes();
        let len =
            u32::try_from(bytes.len()).map_err(|_| pyo3::exceptions::PyOverflowError::new_err("send too large"))?;
        let entry = opcode::Send::new(types::Fd(fd), bytes.as_ptr(), len)
            .flags(libc::MSG_NOSIGNAL)
            .build();
        self.with(|state| {
            state.queue(
                Request::Send {
                    _keepalive: data.unbind(),
                },
                entry,
            )
        })
    }
    fn cancel(&self, op: u64) -> PyResult<()> {
        self.with(|state| {
            if state.active.contains_key(&op) {
                state.push(opcode::AsyncCancel::new(op).build().user_data(0))?;
            }
            state.flush()
        })
    }
    fn flush(&self) -> PyResult<()> {
        self.with(State::flush)
    }
    fn drain<'py>(&self, py: Python<'py>, limit: usize) -> PyResult<Bound<'py, PyList>> {
        if limit == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err("positive limit required"));
        }
        self.lock()?
            .as_mut()
            .ok_or_else(|| PyRuntimeError::new_err("closed transport"))?
            .drain(py, limit)
    }
    fn close(&self) -> PyResult<()> {
        if let Some(state) = self.lock()?.take() {
            state.close()?;
        }
        Ok(())
    }
}

impl Drop for UringTransport {
    fn drop(&mut self) {
        if let Some(state) = self.inner.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = state.close();
        }
    }
}
