//! Linux TCP experiments. No application framing, parsing or protocol state.
use std::{
    collections::HashMap,
    io::{self, IoSlice, Read, Write},
    net::TcpStream,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::{Arc, Mutex, Weak},
};

use mio::Interest;
use pyo3::{
    IntoPyObjectExt,
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
    types::PyBytes,
};

use crate::{events::Waiter, io::schedule::ScheduledIO, runtime::Runtime};

fn check_limit(limit: usize) -> PyResult<()> {
    if !(1..=256).contains(&limit) {
        return Err(PyValueError::new_err("batch size must be in 1..256"));
    }
    Ok(())
}

fn closed() -> PyErr {
    io::Error::from_raw_os_error(libc::EBADF).into()
}

struct Registration {
    runtime: Py<Runtime>,
    io: Arc<ScheduledIO>,
}

impl Registration {
    fn check(&self) -> PyResult<()> {
        if self.io.is_shutdown() {
            return Err(PyRuntimeError::new_err(
                "socket registration belongs to a stopped runtime",
            ));
        }
        Ok(())
    }

    fn new(py: Python<'_>, fd: RawFd, interest: Interest) -> PyResult<Self> {
        let runtime = crate::get_runtime(py)?.clone_ref(py);
        let io = runtime.get().io_register(fd, interest)?;
        Ok(Self { runtime, io })
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.runtime.get().io_deregister(&self.io);
    }
}

struct Connection {
    // Drop registration before the kernel can recycle the socket number.
    registration: Option<Registration>,
    stream: TcpStream,
    busy: [bool; 2],
    watched: Weak<OwnedFd>,
}

#[pyclass(frozen, module = "tonio._tonio")]
pub(super) struct TcpLease(Mutex<Option<Connection>>);

impl TcpLease {
    fn wrap(conn: Connection) -> Self {
        Self(Mutex::new(Some(conn)))
    }

    fn receive<'py>(&self, py: Python<'py>, size: usize, reserved: bool) -> PyResult<Bound<'py, PyBytes>> {
        if size == 0 {
            return Err(PyValueError::new_err("size must be positive"));
        }
        // recv may return a short prefix. Avoid initializing a Python-sized
        // heap buffer on each call, including EAGAIN and EOF.
        let mut buf = [0u8; 8192];
        let limit = size.min(buf.len());
        let n = {
            let mut state = self.0.lock().unwrap();
            let conn = state.as_mut().ok_or_else(closed)?;
            if conn.busy[0] != reserved {
                return Err(PyRuntimeError::new_err("invalid read reservation"));
            }
            conn.stream.read(&mut buf[..limit])?
        };
        Ok(PyBytes::new(py, &buf[..n]))
    }

    fn write(&self, first: &[u8], second: Option<&[u8]>, reserved: bool) -> PyResult<usize> {
        let mut state = self.0.lock().unwrap();
        let conn = state.as_mut().ok_or_else(closed)?;
        if conn.busy[1] != reserved {
            return Err(PyRuntimeError::new_err("invalid write reservation"));
        }
        Ok(if let Some(tail) = second {
            conn.stream.write_vectored(&[IoSlice::new(first), IoSlice::new(tail)])?
        } else {
            conn.stream.write(first)?
        })
    }
}

#[pymethods]
impl TcpLease {
    fn close(&self) {
        self.0.lock().unwrap().take();
    }

    fn recv_nowait<'py>(&self, py: Python<'py>, size: usize) -> PyResult<Bound<'py, PyBytes>> {
        self.receive(py, size, false)
    }

    #[pyo3(signature = (first, second=None))]
    fn send_nowait(&self, first: &[u8], second: Option<&[u8]>) -> PyResult<usize> {
        self.write(first, second, false)
    }

    fn _begin(&self, writing: bool) -> PyResult<()> {
        let mut state = self.0.lock().unwrap();
        let conn = state.as_mut().ok_or_else(closed)?;
        let busy = &mut conn.busy[usize::from(writing)];
        if *busy {
            return Err(PyRuntimeError::new_err("operation already in progress"));
        }
        *busy = true;
        Ok(())
    }

    fn _end(&self, writing: bool) {
        if let Some(conn) = self.0.lock().unwrap().as_mut() {
            conn.busy[usize::from(writing)] = false;
        }
    }

    fn _read<'py>(&self, py: Python<'py>, size: usize) -> PyResult<Bound<'py, PyBytes>> {
        self.receive(py, size, true)
    }

    fn _write(&self, data: &[u8], offset: usize) -> PyResult<usize> {
        self.write(
            data.get(offset..)
                .ok_or_else(|| PyValueError::new_err("offset exceeds buffer"))?,
            None,
            true,
        )
    }

    fn _arm(&self, py: Python<'_>, writing: bool) -> PyResult<Option<Py<Waiter>>> {
        let mut state = self.0.lock().unwrap();
        let conn = state.as_mut().ok_or_else(closed)?;
        if !conn.busy[usize::from(writing)] {
            return Err(PyRuntimeError::new_err("operation not reserved"));
        }
        let fd = conn.stream.as_raw_fd();
        let reg = match &mut conn.registration {
            Some(reg) => reg,
            slot => slot.insert(Registration::new(py, fd, Interest::READABLE | Interest::WRITABLE)?),
        };
        reg.check()?;
        if writing {
            reg.io.arm_w(py, None)
        } else {
            reg.io.arm_r(py, None)
        }
    }

    fn _consume(&self, writing: bool) -> PyResult<()> {
        let state = self.0.lock().unwrap();
        let reg = state
            .as_ref()
            .and_then(|c| c.registration.as_ref())
            .ok_or_else(closed)?;
        if writing {
            reg.io.consume_w();
        } else {
            reg.io.consume_r();
        }
        Ok(())
    }
}

// Both entry points run under the owned listener lock. SOCK_NONBLOCK on
// accept4 affects only the child, and Python's socket mode can be stale.
fn check_listener(fd: RawFd) -> PyResult<()> {
    // SAFETY: F_GETFL accepts a descriptor number and no further arguments.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    if flags & libc::O_NONBLOCK == 0 {
        return Err(PyValueError::new_err("blocking listener"));
    }
    Ok(())
}

const ACCEPT_RETRIES: usize = 16;

enum Accept {
    Child(TcpLease),
    Status(i32),
}

fn accept_next(fd: RawFd, attempts: &mut usize) -> PyResult<Accept> {
    while *attempts > 0 {
        *attempts -= 1;
        // SAFETY: no address requested; accept4 creates an independent socket.
        let child = unsafe {
            libc::accept4(
                fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            )
        };
        if child < 0 {
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::ECONNABORTED | libc::EINTR) => continue,
                Some(code @ (libc::EAGAIN | libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)) => {
                    return Ok(Accept::Status(code));
                }
                _ => return Err(err.into()),
            }
        }
        // SAFETY: child is a newly accepted, unaliased socket owned here.
        let stream = unsafe { TcpStream::from_raw_fd(child) };
        stream.set_nodelay(true)?;
        return Ok(Accept::Child(TcpLease::wrap(Connection {
            registration: None,
            stream,
            busy: [false; 2],
            watched: Weak::new(),
        })));
    }
    // Retry budget exhausted without EAGAIN: yield rather than waiting for an edge.
    Ok(Accept::Status(0))
}

#[pyfunction]
pub(super) fn _accept_tcp_one(py: Python<'_>, sock: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
    let fd = sock.call_method0(pyo3::intern!(py, "fileno"))?.extract()?;
    check_listener(fd)?;
    let mut attempts = 1 + ACCEPT_RETRIES;
    match accept_next(fd, &mut attempts)? {
        Accept::Child(child) => child.into_py_any(py),
        Accept::Status(status) => status.into_py_any(py),
    }
}

#[pyfunction]
pub(super) fn _accept_tcp_batch(fd: RawFd, limit: usize) -> PyResult<(Vec<TcpLease>, i32)> {
    check_limit(limit)?;
    check_listener(fd)?;
    let mut result = Vec::with_capacity(limit);
    let mut attempts = limit + ACCEPT_RETRIES;
    while result.len() < limit {
        match accept_next(fd, &mut attempts)? {
            Accept::Child(child) => result.push(child),
            Accept::Status(status) => return Ok((result, status)),
        }
    }
    Ok((result, 0))
}

struct Pool {
    watch: Registration,
    epoll: Arc<OwnedFd>,
    parked: HashMap<RawFd, Connection>,
    capacity: usize,
}

impl Pool {
    fn arm(&self, fd: RawFd, op: i32) -> io::Result<()> {
        let mut ev = libc::epoll_event {
            events: (libc::EPOLLIN | libc::EPOLLRDHUP | libc::EPOLLONESHOT) as u32,
            u64: fd as u64,
        };
        // SAFETY: both descriptors are owned under locks and ev lives through the call.
        if unsafe { libc::epoll_ctl(self.epoll.as_raw_fd(), op, fd, &raw mut ev) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
pub(super) struct TcpIdle(Mutex<Option<Pool>>);

#[pymethods]
impl TcpIdle {
    #[new]
    fn new(py: Python<'_>, capacity: usize) -> PyResult<Self> {
        if capacity == 0 {
            return Err(PyValueError::new_err("capacity must be positive"));
        }
        // SAFETY: the successful syscall returns a fresh, uniquely owned fd.
        let raw = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if raw < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let epoll = unsafe { OwnedFd::from_raw_fd(raw) };
        let watch = Registration::new(py, raw, Interest::READABLE)?;
        Ok(Self(Mutex::new(Some(Pool {
            watch,
            epoll: Arc::new(epoll),
            parked: HashMap::new(),
            capacity,
        }))))
    }

    fn try_park(&self, stream: &TcpLease) -> PyResult<bool> {
        let mut state = self.0.lock().unwrap();
        let pool = state.as_mut().ok_or_else(closed)?;
        pool.watch.check()?;
        if pool.parked.len() >= pool.capacity {
            return Ok(false);
        }
        let mut owner = stream.0.lock().unwrap();
        let conn = owner.as_mut().ok_or_else(closed)?;
        if conn.busy[0] || conn.busy[1] {
            return Err(PyRuntimeError::new_err("cannot transfer a busy stream"));
        }
        let fd = conn.stream.as_raw_fd();
        if conn.watched.as_ptr() == Arc::as_ptr(&pool.epoll) {
            pool.arm(fd, libc::EPOLL_CTL_MOD)?;
        } else {
            if let Some(previous) = conn.watched.upgrade() {
                // SAFETY: both fds remain owned until the call returns. DEL
                // ignores the event pointer. Only disabled watches migrate.
                if unsafe { libc::epoll_ctl(previous.as_raw_fd(), libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut()) } < 0 {
                    return Err(io::Error::last_os_error().into());
                }
                conn.watched = Weak::new();
            }
            pool.arm(fd, libc::EPOLL_CTL_ADD)?;
            conn.watched = Arc::downgrade(&pool.epoll);
        }
        conn.registration = None;
        pool.parked.insert(fd, owner.take().unwrap());
        Ok(true)
    }

    fn _drain(&self, limit: usize) -> PyResult<Vec<TcpLease>> {
        check_limit(limit)?;
        let mut state = self.0.lock().unwrap();
        let pool = state.as_mut().ok_or_else(closed)?;
        pool.watch.check()?;
        pool.watch.io.consume_r();
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 256];
        // SAFETY: limit is bounded by events.len(). Poll and ownership transfer
        // share a lock, so no parked fd can close or be reused in between.
        let n = unsafe { libc::epoll_wait(pool.epoll.as_raw_fd(), events.as_mut_ptr(), limit as i32, 0) };
        if n < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let mut ready = Vec::with_capacity(n as usize);
        for event in &events[..n as usize] {
            if let Some(conn) = pool.parked.remove(&(event.u64 as RawFd)) {
                ready.push(TcpLease::wrap(conn));
            }
        }
        Ok(ready)
    }

    fn _arm(&self, py: Python<'_>) -> PyResult<Option<Py<Waiter>>> {
        let state = self.0.lock().unwrap();
        let pool = state.as_ref().ok_or_else(closed)?;
        pool.watch.check()?;
        pool.watch.io.arm_r(py, None)
    }

    fn close(&self) {
        let old = self.0.lock().unwrap().take();
        drop(old);
    }
}
