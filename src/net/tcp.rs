//! Linux TCP streams and listeners whose `recv`, `send_all` and `accept` run natively.
//!
//! Each operation returns an awaitable. It tries the syscall on the first poll,
//! parks on the socket's readiness only when the kernel says "try again", and
//! retries after the wake. A Python coroutine frame is never created, and the
//! only Python objects on the fast path are the awaitable and its result.
use std::{
    io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use mio::Interest;
use pyo3::{
    exceptions::{PyOSError, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyBytes, PyTuple},
};

use super::native::Registration;
use crate::{
    awaitable::{AwaitOp, Poll},
    events::Waiter,
};

/// One `recv` never reads more than this, so the buffer can live on the stack.
const RECV_CAP: usize = 65_536;
const SMALL_RECV: usize = 8_192;
/// POSIX guarantees at least 16 iovecs per `sendmsg`.
const IOV_BATCH: usize = 16;

/// Build `OSError(errno, message)` so Python picks the subclass and fills `errno`.
fn os_error(err: io::Error) -> PyErr {
    match err.raw_os_error() {
        Some(code) => {
            let text = err.to_string();
            let message = text.split(" (os error").next().unwrap_or(&text).to_owned();
            PyOSError::new_err((code, message))
        }
        None => err.into(),
    }
}

fn closed() -> PyErr {
    os_error(io::Error::from_raw_os_error(libc::EBADF))
}

fn is_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
    )
}

/// Run a nonblocking syscall that returns a byte count. `None` means EAGAIN.
fn nonblocking(mut call: impl FnMut() -> isize) -> io::Result<Option<usize>> {
    loop {
        let n = call();
        if n >= 0 {
            return Ok(Some(n.unsigned_abs()));
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => {}
            Some(libc::EAGAIN) => return Ok(None),
            _ => return Err(err),
        }
    }
}

/// What one poll of an operation produced.
enum Step<T> {
    Done(T),
    Wait(Py<Waiter>),
}

/// The state shared by streams and listeners: a descriptor that is closed only
/// after its registration is gone, so the kernel cannot recycle the number
/// while the runtime still maps it.
struct Socket {
    // Field order matters: the registration must drop before the descriptor.
    registration: Option<Registration>,
    fd: OwnedFd,
}

impl Socket {
    fn raw(&self) -> RawFd {
        self.fd.as_raw_fd()
    }

    fn arm(&mut self, py: Python<'_>, writing: bool) -> PyResult<Option<Py<Waiter>>> {
        let fd = self.fd.as_raw_fd();
        let registration = match &mut self.registration {
            Some(registration) => registration,
            slot => slot.insert(Registration::new(py, fd, Interest::READABLE | Interest::WRITABLE)?),
        };
        registration.check()?;
        Ok(registration.io.arm_direct(py, writing))
    }

    /// Forget the data edge that woke us but keep a close or error edge: a short read does
    /// not report one, and skipping the next syscall after a short read would then park forever.
    fn consume_readable(&self) {
        if let Some(registration) = &self.registration {
            registration.io.consume_readable();
        }
    }

    fn consume_read_lossy(&self) -> bool {
        self.registration
            .as_ref()
            .is_some_and(|registration| registration.io.consume_r_lossy())
    }

    /// Forget the readiness that woke us, so the next arm waits for a new edge.
    fn consume(&self, writing: bool) {
        if let Some(registration) = &self.registration {
            if writing {
                registration.io.consume_w();
            } else {
                registration.io.consume_r();
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Direction {
    /// Set while an operation is parked, so a second one fails instead of racing it.
    busy: bool,
}

struct StreamState {
    socket: Socket,
    read: Direction,
    write: Direction,
    /// The last read came back short. The next read waits for an edge first.
    drained: bool,
}

/// An accepted TCP connection. One reader and one writer may run at once.
#[pyclass(frozen, module = "tonio._tonio")]
pub(super) struct TcpStream {
    state: Mutex<Option<StreamState>>,
    disconnected: AtomicBool,
    recv_cache: Mutex<Option<Py<RecvOp>>>,
    send_cache: Mutex<Option<Py<SendOp>>>,
}

impl TcpStream {
    fn from_fd(fd: OwnedFd) -> Self {
        Self {
            state: Mutex::new(Some(StreamState {
                socket: Socket {
                    registration: None,
                    fd,
                },
                read: Direction { busy: false },
                write: Direction { busy: false },
                drained: false,
            })),
            disconnected: AtomicBool::new(false),
            recv_cache: Mutex::new(None),
            send_cache: Mutex::new(None),
        }
    }

    fn fail(&self, err: io::Error) -> PyErr {
        if is_disconnect(&err) {
            self.disconnected.store(true, Ordering::Relaxed);
        }
        os_error(err)
    }

    /// Release a parked direction after the operation ends for any reason.
    fn release(&self, writing: bool) {
        if let Some(state) = lock(&self.state).as_mut() {
            if writing {
                state.write.busy = false;
            } else {
                state.read.busy = false;
            }
        }
    }

    fn recv_step<'py>(
        &self,
        py: Python<'py>,
        buf: &mut [MaybeUninit<u8>],
        parked: &mut bool,
    ) -> PyResult<Step<Bound<'py, PyBytes>>> {
        let mut guard = lock(&self.state);
        let state = guard.as_mut().ok_or_else(closed)?;
        let first = !*parked;
        if first {
            if state.read.busy {
                return Err(PyRuntimeError::new_err("another read is in progress"));
            }
        } else {
            state.socket.consume_readable();
        }
        let limit = buf.len();
        let mut skip = first && state.drained;
        let mut wiped = false;
        loop {
            if !skip {
                // SAFETY: the descriptor stays open while the lock is held, and
                // recv writes at most `limit <= RECV_CAP` bytes into buf.
                let received = nonblocking(|| unsafe {
                    libc::recv(state.socket.raw(), buf.as_mut_ptr().cast(), limit, 0)
                });
                match received {
                    Ok(Some(n)) => {
                        state.drained = !wiped && 0 < n && n < limit;
                        if *parked {
                            state.read.busy = false;
                            *parked = false;
                        }
                        // SAFETY: recv initialised the first n bytes.
                        let data = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
                        return Ok(Step::Done(PyBytes::new(py, data)));
                    }
                    Ok(None) => {}
                    Err(err) => {
                        if *parked {
                            state.read.busy = false;
                            *parked = false;
                        }
                        return Err(self.fail(err));
                    }
                }
            }
            let tried = !skip;
            skip = false;
            match state.socket.arm(py, false) {
                Ok(Some(waiter)) => {
                    state.read.busy = true;
                    *parked = true;
                    return Ok(Step::Wait(waiter));
                }
                //: the full consume can erase a close edge that arrived together with the data. A short
                //  read after it proves nothing about the end of the stream, so it must not set `drained`.
                Ok(None) if tried => wiped |= state.socket.consume_read_lossy(),
                Ok(None) => state.socket.consume_readable(),
                Err(err) => {
                    if *parked {
                        state.read.busy = false;
                        *parked = false;
                    }
                    return Err(err);
                }
            }
        }
    }

    fn send_step(&self, py: Python<'_>, send: &mut SendState) -> PyResult<Step<()>> {
        let mut guard = lock(&self.state);
        let state = guard.as_mut().ok_or_else(closed)?;
        let first = !send.parked;
        if first {
            if state.write.busy {
                return Err(PyRuntimeError::new_err("another write is in progress"));
            }
        } else {
            state.socket.consume(true);
        }
        let outcome = loop {
            let Some(buffers) = send.next_batch(py) else {
                break Ok(Step::Done(()));
            };
            let sent = nonblocking(|| buffers.send(state.socket.raw()));
            match sent {
                Ok(Some(0)) => break Err(io::Error::from_raw_os_error(libc::EPIPE)),
                Ok(Some(n)) => send.advance(py, n),
                Ok(None) => match state.socket.arm(py, true) {
                    Ok(Some(waiter)) => {
                        state.write.busy = true;
                        send.parked = true;
                        return Ok(Step::Wait(waiter));
                    }
                    Ok(None) => state.socket.consume(true),
                    Err(err) => {
                        if send.parked {
                            state.write.busy = false;
                            send.parked = false;
                        }
                        return Err(err);
                    }
                },
                Err(err) => break Err(err),
            }
        };
        if send.parked {
            state.write.busy = false;
            send.parked = false;
        }
        outcome.map_err(|err| self.fail(err))
    }
}

#[pymethods]
impl TcpStream {
    /// True once a send or receive failed because the peer went away.
    #[getter]
    fn disconnected(&self) -> bool {
        self.disconnected.load(Ordering::Relaxed)
    }

    /// Read up to `size` bytes. A short read is normal and empty bytes mean EOF.
    #[pyo3(signature = (size = 65_536))]
    fn recv(slf: &Bound<'_, Self>, size: isize) -> PyResult<Py<RecvOp>> {
        let limit = usize::try_from(size)
            .ok()
            .filter(|&size| size > 0)
            .ok_or_else(|| PyValueError::new_err("size must be positive"))?;
        let py = slf.py();
        let active = RecvActive {
            stream: slf.clone().unbind(),
            limit: limit.min(RECV_CAP),
            parked: false,
        };
        let mut cache = lock(&slf.get().recv_cache);
        if let Some(op) = cache.as_ref()
            && is_unshared(op)
        {
            op.bind(py).borrow_mut().active = Some(active);
            return Ok(op.clone_ref(py));
        }
        let op = Py::new(py, RecvOp { active: Some(active) })?;
        *cache = Some(op.clone_ref(py));
        Ok(op)
    }

    /// Send every byte of `data` and `parts`. Cancelling may leave a prefix sent.
    #[pyo3(signature = (data, *parts))]
    fn send_all(slf: &Bound<'_, Self>, data: &Bound<'_, PyAny>, parts: &Bound<'_, PyTuple>) -> PyResult<Py<SendOp>> {
        let first = as_bytes(data)?;
        let rest = parts
            .iter()
            .map(|part| as_bytes(&part))
            .collect::<PyResult<Vec<_>>>()?;
        let py = slf.py();
        let active = SendActive {
            stream: slf.clone().unbind(),
            send: SendState {
                first,
                rest,
                index: 0,
                offset: 0,
                parked: false,
            },
        };
        let mut cache = lock(&slf.get().send_cache);
        if let Some(op) = cache.as_ref()
            && is_unshared(op)
        {
            op.bind(py).borrow_mut().active = Some(active);
            return Ok(op.clone_ref(py));
        }
        let op = Py::new(py, SendOp { active: Some(active) })?;
        *cache = Some(op.clone_ref(py));
        Ok(op)
    }

    /// Close the socket now. Parked operations fail with EBADF.
    fn close(&self) {
        let state = lock(&self.state).take();
        drop(state);
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyResult<PyRef<'_, Self>> {
        if lock(&slf.state).is_none() {
            return Err(closed());
        }
        Ok(slf)
    }

    #[pyo3(signature = (*_args))]
    fn __exit__(&self, _args: &Bound<'_, PyTuple>) {
        self.close();
    }
}

fn as_bytes(obj: &Bound<'_, PyAny>) -> PyResult<Py<PyBytes>> {
    if let Ok(bytes) = obj.cast_exact::<PyBytes>() {
        return Ok(bytes.clone().unbind());
    }
    // SAFETY: PyObject_CheckBuffer only reads the type of a live object.
    if unsafe { pyo3::ffi::PyObject_CheckBuffer(obj.as_ptr()) } == 0 {
        return Err(pyo3::exceptions::PyTypeError::new_err("expected a bytes-like object"));
    }
    // A bytearray or memoryview may change while we wait, so send a snapshot.
    let bytes = obj.py().get_type::<PyBytes>().call1((obj,))?;
    Ok(bytes.cast_into_exact::<PyBytes>()?.unbind())
}

/// The bytes still to send, as a cursor over `first` followed by `rest`.
struct SendState {
    first: Py<PyBytes>,
    rest: Vec<Py<PyBytes>>,
    index: usize,
    offset: usize,
    parked: bool,
}

/// Up to `IOV_BATCH` non-empty slices starting at the cursor.
struct Batch {
    iov: [libc::iovec; IOV_BATCH],
    len: usize,
}

impl Batch {
    fn send(&self, fd: RawFd) -> isize {
        // SAFETY: each iovec points into a bytes object that the operation keeps
        // alive, and msghdr is plain data that zeroed memory initialises.
        unsafe {
            if self.len == 1 {
                return libc::send(fd, self.iov[0].iov_base, self.iov[0].iov_len, libc::MSG_NOSIGNAL);
            }
            let mut msg: libc::msghdr = std::mem::zeroed();
            msg.msg_iov = self.iov.as_ptr().cast_mut();
            msg.msg_iovlen = self.len as _;
            libc::sendmsg(fd, &raw const msg, libc::MSG_NOSIGNAL)
        }
    }
}

impl SendState {
    fn count(&self) -> usize {
        1 + self.rest.len()
    }

    fn at<'a>(&'a self, py: Python<'a>, index: usize) -> &'a [u8] {
        let object = if index == 0 { &self.first } else { &self.rest[index - 1] };
        object.bind(py).as_bytes()
    }

    fn next_batch(&self, py: Python<'_>) -> Option<Batch> {
        let mut batch = Batch {
            iov: [libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            }; IOV_BATCH],
            len: 0,
        };
        let mut index = self.index;
        let mut offset = self.offset;
        while index < self.count() && batch.len < IOV_BATCH {
            let part = &self.at(py, index)[offset..];
            if !part.is_empty() {
                batch.iov[batch.len] = libc::iovec {
                    iov_base: part.as_ptr().cast_mut().cast(),
                    iov_len: part.len(),
                };
                batch.len += 1;
            }
            index += 1;
            offset = 0;
        }
        (batch.len > 0).then_some(batch)
    }

    fn advance(&mut self, py: Python<'_>, mut sent: usize) {
        while sent > 0 {
            let left = self.at(py, self.index).len() - self.offset;
            if sent < left {
                self.offset += sent;
                return;
            }
            sent -= left;
            self.index += 1;
            self.offset = 0;
        }
    }
}

/// True when the cache holds the only reference, so nobody can still be awaiting the object.
fn is_unshared<T>(op: &Py<T>) -> bool {
    // SAFETY: the pointer comes from a live bound object.
    unsafe { pyo3::ffi::PyUnstable_Object_IsUniquelyReferenced(op.as_ptr()) != 0 }
}

fn finished() -> PyErr {
    PyRuntimeError::new_err("cannot reuse an operation that already finished")
}

struct RecvActive {
    stream: Py<TcpStream>,
    limit: usize,
    parked: bool,
}

/// One read. A stream keeps its finished `RecvOp` and hands it out again, so the common
/// case allocates nothing. An operation that is still referenced elsewhere is never reused.
#[pyclass(module = "tonio._tonio")]
pub(super) struct RecvOp {
    active: Option<RecvActive>,
}

impl RecvOp {
    fn poll(&mut self, py: Python<'_>) -> PyResult<Poll> {
        let Some(active) = self.active.as_mut() else {
            return Err(finished());
        };
        let RecvActive { stream, limit, parked } = active;
        let stream = stream.get();
        let limit = *limit;
        // Most reads are small requests, so keep their stack buffer small.
        let step = if limit <= SMALL_RECV {
            let mut buf = [MaybeUninit::<u8>::uninit(); SMALL_RECV];
            stream.recv_step(py, &mut buf[..limit], parked)
        } else {
            let mut buf = [MaybeUninit::<u8>::uninit(); RECV_CAP];
            stream.recv_step(py, &mut buf[..limit], parked)
        };
        match step {
            Ok(Step::Wait(waiter)) => Ok(Poll::Wait(waiter.into_any())),
            Ok(Step::Done(data)) => {
                let data = data.into_any().unbind();
                self.active = None;
                Ok(Poll::Ready(data))
            }
            Err(err) => {
                self.active = None;
                Err(err)
            }
        }
    }

    fn abandon(&mut self) {
        if let Some(active) = self.active.take()
            && active.parked
        {
            active.stream.get().release(false);
        }
    }
}

impl AwaitOp for RecvOp {
    fn poll_op(&mut self, py: Python<'_>, _sent: Bound<'_, PyAny>) -> PyResult<Poll> {
        self.poll(py)
    }
}

impl Drop for RecvOp {
    fn drop(&mut self) {
        self.abandon();
    }
}

#[pymethods]
impl RecvOp {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn send(&mut self, py: Python<'_>, _value: Py<PyAny>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn throw(&mut self, value: Bound<'_, PyAny>) -> PyResult<()> {
        self.abandon();
        Err(PyErr::from_value(value))
    }

    fn close(&mut self) {
        self.abandon();
    }
}

struct SendActive {
    stream: Py<TcpStream>,
    send: SendState,
}

/// One write, reused like `RecvOp`.
#[pyclass(module = "tonio._tonio")]
pub(super) struct SendOp {
    active: Option<SendActive>,
}

impl SendOp {
    fn poll(&mut self, py: Python<'_>) -> PyResult<Poll> {
        let Some(active) = self.active.as_mut() else {
            return Err(finished());
        };
        let step = active.stream.get().send_step(py, &mut active.send);
        match step {
            Ok(Step::Wait(waiter)) => Ok(Poll::Wait(waiter.into_any())),
            Ok(Step::Done(())) => {
                self.active = None;
                Ok(Poll::Ready(py.None()))
            }
            Err(err) => {
                self.active = None;
                Err(err)
            }
        }
    }

    fn abandon(&mut self) {
        if let Some(active) = self.active.take()
            && active.send.parked
        {
            active.stream.get().release(true);
        }
    }
}

impl AwaitOp for SendOp {
    fn poll_op(&mut self, py: Python<'_>, _sent: Bound<'_, PyAny>) -> PyResult<Poll> {
        self.poll(py)
    }
}

impl Drop for SendOp {
    fn drop(&mut self) {
        self.abandon();
    }
}

#[pymethods]
impl SendOp {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn send(&mut self, py: Python<'_>, _value: Py<PyAny>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn throw(&mut self, value: Bound<'_, PyAny>) -> PyResult<()> {
        self.abandon();
        Err(PyErr::from_value(value))
    }

    fn close(&mut self) {
        self.abandon();
    }
}

struct ListenerState {
    socket: Socket,
    busy: bool,
}

/// A nonblocking listening socket. Accepted streams inherit its socket options.
#[pyclass(frozen, module = "tonio._tonio")]
pub(super) struct TcpListener {
    state: Mutex<Option<ListenerState>>,
}

impl TcpListener {
    fn accept_step(&self, py: Python<'_>, parked: &mut bool) -> PyResult<Step<TcpStream>> {
        let mut guard = lock(&self.state);
        let state = guard.as_mut().ok_or_else(closed)?;
        if *parked {
            state.socket.consume(false);
        } else if state.busy {
            return Err(PyRuntimeError::new_err("another accept is in progress"));
        }
        loop {
            // SAFETY: no peer address is requested, and a successful accept4
            // returns a new descriptor that nothing else owns.
            let child = nonblocking(|| unsafe {
                libc::accept4(
                    state.socket.raw(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                ) as isize
            });
            let failure = match child {
                Ok(Some(fd)) => {
                    if *parked {
                        state.busy = false;
                        *parked = false;
                    }
                    // SAFETY: accept4 returned this descriptor just now.
                    let owned = unsafe { OwnedFd::from_raw_fd(fd as RawFd) };
                    return Ok(Step::Done(TcpStream::from_fd(owned)));
                }
                Ok(None) => None,
                // The client left before we got to it. Take the next one.
                Err(err) if err.raw_os_error() == Some(libc::ECONNABORTED) => continue,
                Err(err) => Some(os_error(err)),
            };
            let outcome = match failure {
                Some(err) => Err(err),
                None => state.socket.arm(py, false),
            };
            match outcome {
                Ok(Some(waiter)) => {
                    state.busy = true;
                    *parked = true;
                    return Ok(Step::Wait(waiter));
                }
                Ok(None) => state.socket.consume(false),
                Err(err) => {
                    if *parked {
                        state.busy = false;
                        *parked = false;
                    }
                    return Err(err);
                }
            }
        }
    }

    fn release(&self) {
        if let Some(state) = lock(&self.state).as_mut() {
            state.busy = false;
        }
    }
}

#[pymethods]
impl TcpListener {
    /// Take ownership of a bound, listening, nonblocking socket descriptor.
    #[new]
    fn new(fd: RawFd) -> PyResult<Self> {
        let mut listening: libc::c_int = 0;
        let mut len = size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: the out pointers are valid for the call. The descriptor is
        // not owned yet, so a failed check leaves it with the caller.
        let probe = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_ACCEPTCONN,
                (&raw mut listening).cast(),
                &raw mut len,
            )
        };
        if probe < 0 {
            return Err(os_error(io::Error::last_os_error()));
        }
        // SAFETY: F_GETFL takes no pointers.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if listening == 0 || flags < 0 || flags & libc::O_NONBLOCK == 0 {
            return Err(PyValueError::new_err("expected a listening nonblocking socket"));
        }
        // SAFETY: the checks passed and the caller hands over ownership.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok(Self {
            state: Mutex::new(Some(ListenerState {
                socket: Socket {
                    registration: None,
                    fd,
                },
                busy: false,
            })),
        })
    }

    /// The local port, which differs from the requested one when that was zero.
    #[getter]
    fn port(&self) -> PyResult<u16> {
        let guard = lock(&self.state);
        let state = guard.as_ref().ok_or_else(closed)?;
        // SAFETY: sockaddr_storage is plain data, and getsockname writes at
        // most `len` bytes into it.
        let (storage, family) = unsafe {
            let mut storage: libc::sockaddr_storage = std::mem::zeroed();
            let mut len = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            if libc::getsockname(state.socket.raw(), (&raw mut storage).cast(), &raw mut len) < 0 {
                return Err(os_error(io::Error::last_os_error()));
            }
            let family = libc::c_int::from(storage.ss_family);
            (storage, family)
        };
        // SAFETY: the family says which sockaddr layout the storage holds.
        let port = unsafe {
            match family {
                libc::AF_INET => (*(&raw const storage).cast::<libc::sockaddr_in>()).sin_port,
                libc::AF_INET6 => (*(&raw const storage).cast::<libc::sockaddr_in6>()).sin6_port,
                _ => return Err(PyValueError::new_err("not an internet socket")),
            }
        };
        Ok(u16::from_be(port))
    }

    /// Wait for one client and return its stream.
    fn accept(slf: &Bound<'_, Self>) -> AcceptOp {
        AcceptOp {
            listener: slf.clone().unbind(),
            parked: false,
        }
    }

    fn close(&self) {
        let state = lock(&self.state).take();
        drop(state);
    }
}

#[pyclass(module = "tonio._tonio")]
pub(super) struct AcceptOp {
    listener: Py<TcpListener>,
    parked: bool,
}

impl AcceptOp {
    fn poll(&mut self, py: Python<'_>) -> PyResult<Poll> {
        match self.listener.get().accept_step(py, &mut self.parked)? {
            Step::Wait(waiter) => Ok(Poll::Wait(waiter.into_any())),
            Step::Done(stream) => Ok(Poll::Ready(Py::new(py, stream)?.into_any())),
        }
    }

    fn abandon(&mut self) {
        if std::mem::take(&mut self.parked) {
            self.listener.get().release();
        }
    }
}

impl AwaitOp for AcceptOp {
    fn poll_op(&mut self, py: Python<'_>, _sent: Bound<'_, PyAny>) -> PyResult<Poll> {
        self.poll(py)
    }
}

impl Drop for AcceptOp {
    fn drop(&mut self) {
        self.abandon();
    }
}

#[pymethods]
impl AcceptOp {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn send(&mut self, py: Python<'_>, _value: Py<PyAny>) -> PyResult<Py<PyAny>> {
        self.poll(py)?.into_yield()
    }

    fn throw(&mut self, value: Bound<'_, PyAny>) -> PyResult<()> {
        self.abandon();
        Err(PyErr::from_value(value))
    }

    fn close(&mut self) {
        self.abandon();
    }
}
