//! Handler-per-connection streams on top of the ring.
//!
//! A handler coroutine owns a `UringStream` and awaits `recv` and `send_all` on it, like the
//! epoll streams. The awaitables here are small iterators that yield a TonIO `Waiter` the
//! first time and finish on the next call, so a waiting `recv` is one suspension. The
//! completion handler stores the received bytes in the connection (the one copy out of the
//! provided buffer) and sets the connection's event. The runtime then resumes the waiting
//! coroutine itself, and `recv` returns the stored bytes. No helper task runs in between.
//!
//! Receives are armed on demand. A connection has a receive in flight only while a coroutine
//! waits for data (or after such a coroutine was cancelled, in which case the late bytes wait
//! in the connection for the next `recv`). `send_all` queues the bytes and returns without
//! suspending, and the entry leaves with the `io_uring_enter` at the end of the loop turn.
//! It suspends only when the unsent bytes of the connection pass the high water mark, until
//! they fall to the low water mark.
use super::*;
use crate::events::Waiter;
use pyo3::exceptions::PyStopIteration;

/// `OSError(errno, message)`, which Python turns into the matching subclass such as
/// `ConnectionResetError`. Converting an `io::Error` would drop the errno attribute.
fn os_error(errno: i32) -> PyErr {
    let message = io::Error::from_raw_os_error(errno).to_string();
    PyOSError::new_err((errno, message))
}

fn closed() -> PyErr {
    os_error(libc::EBADF)
}

/// The state of a one-shot awaitable. It is created `NEW`, becomes `PARKED` once it yielded
/// its waiter, and `DONE` when it finished or was cancelled.
const NEW: u8 = 0;
const PARKED: u8 = 1;
const DONE: u8 = 2;

fn finish<T>(value: Py<T>) -> PyErr {
    PyStopIteration::new_err(value.into_any())
}

/// The exception for `throw`, from either the one argument or the old three argument form.
fn thrown(args: &Bound<'_, PyTuple>) -> PyErr {
    let pick = if args.len() >= 2 && !args.get_item(1).is_ok_and(|v| v.is_none()) { 1 } else { 0 };
    match args.get_item(pick) {
        Ok(v) => PyErr::from_value(v),
        Err(err) => err,
    }
}

/// One accepted connection, owned by one handler. Valid only on the runtime thread.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct UringStream {
    pub(super) slot: u32,
    pub(super) gn: u32,
    pub(super) flags: Arc<StreamFlags>,
}

impl UringStream {
    fn live<R>(&self, f: impl FnOnce(&mut Inner) -> R) -> PyResult<Option<R>> {
        with(|r| r.conn_live(self.slot, self.gn).then(|| f(r)))
    }

    fn bytes_of<'py>(py: Python<'py>, data: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
        match data.cast::<PyBytes>() {
            Ok(b) => Ok(b.clone()),
            Err(_) => py.get_type::<PyBytes>().call1((data,))?.cast_into().map_err(Into::into),
        }
    }
}

#[pymethods]
impl UringStream {
    /// Wait for up to `size` bytes. An empty result means the peer closed its side.
    #[pyo3(signature = (size = 65536))]
    fn recv(&self, size: isize) -> PyResult<RecvWait> {
        if size <= 0 {
            return Err(PyValueError::new_err("size must be positive"));
        }
        Ok(RecvWait {
            stream: self.flags.clone(),
            slot: self.slot,
            gn: self.gn,
            size: size.min(u32::MAX as isize) as u32,
            state: AtomicU8::new(NEW),
        })
    }

    /// Queue every byte for sending. Suspends only above the high water mark.
    #[pyo3(signature = (data, *parts))]
    fn send_all(&self, py: Python<'_>, data: &Bound<'_, PyAny>, parts: &Bound<'_, PyTuple>) -> PyResult<SendWait> {
        let first = Self::bytes_of(py, data)?;
        let payload = if parts.is_empty() {
            first
        } else {
            let mut joined = first.as_bytes().to_vec();
            for part in parts.iter() {
                joined.extend_from_slice(Self::bytes_of(py, &part)?.as_bytes());
            }
            PyBytes::new(py, &joined)
        };
        Ok(SendWait {
            stream: self.flags.clone(),
            slot: self.slot,
            gn: self.gn,
            data: payload.unbind(),
            state: AtomicU8::new(NEW),
        })
    }

    /// Send what is queued, then close. Reads end at once.
    fn close(&self) -> PyResult<()> {
        self.live(|r| r.close_after_flush(self.slot)).map(drop)
    }

    /// Drop what is queued and close now.
    fn abort(&self) -> PyResult<()> {
        self.live(|r| r.lose(self.slot, None)).map(drop)
    }

    /// True once `recv` or `send_all` raised because the connection broke.
    #[getter]
    fn disconnected(&self) -> bool {
        self.flags.disconnected.load(Ordering::Acquire)
    }

    /// True if the idle timeout closed the connection.
    #[getter]
    fn timed_out(&self) -> bool {
        self.flags.timed_out.load(Ordering::Acquire)
    }

    fn get_write_buffer_size(&self) -> PyResult<usize> {
        Ok(self.live(|r| r.conns[self.slot as usize].qbytes)?.unwrap_or(0))
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (*_exc))]
    fn __exit__(&self, _exc: &Bound<'_, PyTuple>) -> PyResult<bool> {
        self.close()?;
        Ok(false)
    }
}

/// What `recv` found out under the borrow of the ring state.
enum Rd {
    Data(Py<PyBytes>),
    Eof,
    Err(i32),
    Closed,
    Park(Py<Event>),
}

/// The awaitable returned by `UringStream.recv`.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct RecvWait {
    stream: Arc<StreamFlags>,
    slot: u32,
    gn: u32,
    size: u32,
    state: AtomicU8,
}

impl RecvWait {
    fn poll(&self, py: Python<'_>, resumed: bool) -> PyResult<Rd> {
        try_with(|r| {
            if !r.conn_live(self.slot, self.gn) {
                return Ok(Rd::Closed);
            }
            let slot = self.slot as usize;
            let size = self.size as usize;
            let idle = r.cfg.idle_timeout.is_some().then_some(r.now);
            let c = &mut r.conns[slot];
            if c.rd_waiting && !resumed {
                return Err(PyRuntimeError::new_err("another read is in progress"));
            }
            c.rd_waiting = false;
            c.idle_since = None;
            if let Some(b) = c.ready.take() {
                let have = b.bind(py).as_bytes().len();
                if have <= size {
                    return Ok(Rd::Data(b));
                }
                //: a cancelled earlier receive asked for more than this one does
                let (head, rest) = {
                    let all = b.bind(py).as_bytes();
                    (PyBytes::new(py, &all[..size]).unbind(), PyBytes::new(py, &all[size..]).unbind())
                };
                c.ready = Some(rest);
                r.graveyard.push(b.into_any());
                return Ok(Rd::Data(head));
            }
            if let Some(e) = c.rerr {
                return Ok(Rd::Err(e));
            }
            if c.eof || c.dead {
                return Ok(Rd::Eof);
            }
            if c.closing {
                return Ok(Rd::Closed);
            }
            c.rd_waiting = true;
            c.want = self.size;
            c.idle_since = idle;
            let event = match &c.revent {
                Some(e) => e.clone_ref(py),
                None => {
                    let e = Py::new(py, Event::new())?;
                    c.revent = Some(e.clone_ref(py));
                    e
                }
            };
            event.get().clear();
            r.arm_recv(self.slot);
            Ok(Rd::Park(event))
        })
        .unwrap_or(Ok(Rd::Closed))
    }

    fn unpark(&self) {
        if self.state.swap(DONE, Ordering::AcqRel) != PARKED {
            return;
        }
        let _ = with(|r| {
            if r.conn_live(self.slot, self.gn) {
                let c = &mut r.conns[self.slot as usize];
                c.rd_waiting = false;
                c.idle_since = None;
            }
        });
    }
}

#[pymethods]
impl RecvWait {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<Waiter>>> {
        let state = self.state.load(Ordering::Acquire);
        if state == DONE {
            return Ok(None);
        }
        match self.poll(py, state == PARKED)? {
            Rd::Park(event) => {
                self.state.store(PARKED, Ordering::Release);
                Ok(Some(Waiter::from_event(py, event, None)))
            }
            Rd::Data(bytes) => {
                self.state.store(DONE, Ordering::Release);
                Err(finish(bytes))
            }
            Rd::Eof => {
                self.state.store(DONE, Ordering::Release);
                Err(finish(PyBytes::new(py, b"").unbind()))
            }
            Rd::Err(errno) => {
                self.state.store(DONE, Ordering::Release);
                self.stream.disconnected.store(true, Ordering::Release);
                Err(os_error(errno))
            }
            Rd::Closed => {
                self.state.store(DONE, Ordering::Release);
                Err(closed())
            }
        }
    }

    #[pyo3(signature = (*args))]
    fn throw(&self, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        self.unpark();
        Err(thrown(args))
    }

    fn close(&self) {
        self.unpark();
    }
}

enum Wr {
    Done,
    Err(i32),
    Closed,
    Park(Py<Event>),
}

/// The awaitable returned by `UringStream.send_all`.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct SendWait {
    stream: Arc<StreamFlags>,
    slot: u32,
    gn: u32,
    data: Py<PyBytes>,
    state: AtomicU8,
}

impl SendWait {
    fn poll(&self, py: Python<'_>, resumed: bool) -> PyResult<Wr> {
        try_with(|r| {
            if !r.conn_live(self.slot, self.gn) {
                return Ok(Wr::Closed);
            }
            let c = &mut r.conns[self.slot as usize];
            if c.wr_waiting && !resumed {
                return Err(PyRuntimeError::new_err("another write is in progress"));
            }
            c.wr_waiting = false;
            if let Some(e) = c.rerr {
                return Ok(Wr::Err(e));
            }
            if c.dead {
                return Ok(Wr::Err(libc::EPIPE));
            }
            if c.closing {
                return Ok(Wr::Closed);
            }
            if !resumed {
                let len = self.data.bind(py).as_bytes().len();
                if len == 0 {
                    return Ok(Wr::Done);
                }
                c.q.push_back(self.data.clone_ref(py));
                c.qbytes += len;
                r.pump_send(self.slot);
            }
            let c = &mut r.conns[self.slot as usize];
            let limit = if resumed { r.cfg.low_water } else { r.cfg.high_water };
            if c.qbytes <= limit {
                return Ok(Wr::Done);
            }
            c.wr_waiting = true;
            let event = match &c.wevent {
                Some(e) => e.clone_ref(py),
                None => {
                    let e = Py::new(py, Event::new())?;
                    c.wevent = Some(e.clone_ref(py));
                    e
                }
            };
            event.get().clear();
            Ok(Wr::Park(event))
        })
        .unwrap_or(Ok(Wr::Closed))
    }

    fn unpark(&self) {
        if self.state.swap(DONE, Ordering::AcqRel) != PARKED {
            return;
        }
        let _ = with(|r| {
            if r.conn_live(self.slot, self.gn) {
                r.conns[self.slot as usize].wr_waiting = false;
            }
        });
    }
}

#[pymethods]
impl SendWait {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<Waiter>>> {
        let state = self.state.load(Ordering::Acquire);
        if state == DONE {
            return Ok(None);
        }
        match self.poll(py, state == PARKED)? {
            Wr::Park(event) => {
                self.state.store(PARKED, Ordering::Release);
                Ok(Some(Waiter::from_event(py, event, None)))
            }
            Wr::Done => {
                self.state.store(DONE, Ordering::Release);
                Ok(None)
            }
            Wr::Err(errno) => {
                self.state.store(DONE, Ordering::Release);
                self.stream.disconnected.store(true, Ordering::Release);
                Err(os_error(errno))
            }
            Wr::Closed => {
                self.state.store(DONE, Ordering::Release);
                Err(closed())
            }
        }
    }

    #[pyo3(signature = (*args))]
    fn throw(&self, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        self.unpark();
        Err(thrown(args))
    }

    fn close(&self) {
        self.unpark();
    }
}

/// The listening side of a stream server: hands accepted streams to one waiting coroutine.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct UringAcceptor {
    pub(super) index: usize,
    pub(super) first: usize,
    pub(super) count: usize,
}

#[pymethods]
impl UringAcceptor {
    /// Wait for the next accepted stream. Returns at once if one is already queued.
    fn accept(&self) -> AcceptWait {
        AcceptWait {
            index: self.index,
            state: AtomicU8::new(NEW),
        }
    }

    /// Stop accepting. Streams nobody took are closed, and a waiting `accept` raises.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let (event, queued) = with(|r| {
            for l in &mut r.listeners[self.first..self.first + self.count] {
                l.closed = true;
            }
            r.sync_accepts();
            let a = &mut r.acceptors[self.index];
            a.closed = true;
            let queued: Vec<_> = a.queue.drain(..).collect();
            for s in &queued {
                r.lose(s.get().slot, None);
            }
            let a = &mut r.acceptors[self.index];
            (std::mem::take(&mut a.parked).then(|| a.event.clone_ref(py)), queued)
        })?;
        drop(queued);
        if let Some(event) = event {
            event.get().set(py);
        }
        Ok(())
    }

    fn queued(&self) -> PyResult<usize> {
        with(|r| r.acceptors[self.index].queue.len())
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct AcceptWait {
    index: usize,
    state: AtomicU8,
}

#[pymethods]
impl AcceptWait {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<Waiter>>> {
        let state = self.state.load(Ordering::Acquire);
        if state == DONE {
            return Ok(None);
        }
        let resumed = state == PARKED;
        let found = try_with(|r| {
            let a = &mut r.acceptors[self.index];
            if a.parked && !resumed {
                return Err(PyRuntimeError::new_err("another accept is in progress"));
            }
            a.parked = false;
            if let Some(s) = a.queue.pop_front() {
                return Ok(Ok(s));
            }
            if a.closed {
                return Ok(Err(None));
            }
            a.parked = true;
            a.event.get().clear();
            Ok(Err(Some(a.event.clone_ref(py))))
        })
        .unwrap_or(Ok(Err(None)))?;
        match found {
            Ok(stream) => {
                self.state.store(DONE, Ordering::Release);
                Err(finish(stream))
            }
            Err(Some(event)) => {
                self.state.store(PARKED, Ordering::Release);
                Ok(Some(Waiter::from_event(py, event, None)))
            }
            Err(None) => {
                self.state.store(DONE, Ordering::Release);
                Err(closed())
            }
        }
    }

    #[pyo3(signature = (*args))]
    fn throw(&self, args: &Bound<'_, PyTuple>) -> PyResult<()> {
        self.unpark();
        Err(thrown(args))
    }

    fn close(&self) {
        self.unpark();
    }
}

impl AcceptWait {
    fn unpark(&self) {
        if self.state.swap(DONE, Ordering::AcqRel) == PARKED {
            let _ = with(|r| r.acceptors[self.index].parked = false);
        }
    }
}

pub(crate) fn init(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<UringStream>()?;
    module.add_class::<RecvWait>()?;
    module.add_class::<SendWait>()?;
    module.add_class::<UringAcceptor>()?;
    module.add_class::<AcceptWait>()?;
    Ok(())
}
