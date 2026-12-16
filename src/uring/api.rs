//! The Python surface: `Uring`, `Transport` and `UringServer`. Every object is a handle into
//! state that lives on the runtime thread, so none of them holds data of its own.
use super::*;
use stream::UringAcceptor;

/// The write side of one accepted connection. Valid only on the runtime thread.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct Transport {
    pub(super) slot: u32,
    pub(super) gn: u32,
}

#[pymethods]
impl Transport {
    /// Queue bytes for sending. The entry is submitted at the end of the loop turn.
    /// Writes after close are dropped, as in asyncio.
    fn write(&self, data: &Bound<'_, PyBytes>) -> PyResult<()> {
        let len = data.as_bytes().len();
        if len == 0 {
            return Ok(());
        }
        let data = data.clone().unbind();
        with(|r| {
            if !r.conn_live(self.slot, self.gn) {
                return;
            }
            let high = r.cfg.high_water;
            let c = &mut r.conns[self.slot as usize];
            if c.closing || c.dead {
                return;
            }
            c.q.push_back(data);
            c.qbytes += len;
            let pause = c.qbytes > high && !c.paused_writes;
            if pause {
                c.paused_writes = true;
                r.notes.push((self.slot, self.gn, Note::PauseWriting));
            }
            r.pump_send(self.slot);
        })
    }

    /// Send what is queued, then close. Reading stops at once.
    fn close(&self) -> PyResult<()> {
        with(|r| {
            if r.conn_live(self.slot, self.gn) {
                r.close_after_flush(self.slot);
            }
        })
    }

    /// Drop what is queued and close now.
    fn abort(&self) -> PyResult<()> {
        with(|r| {
            if r.conn_live(self.slot, self.gn) {
                r.lose(self.slot, None);
            }
        })
    }

    fn is_closing(&self) -> PyResult<bool> {
        with(|r| {
            !r.conn_live(self.slot, self.gn) || {
                let c = &r.conns[self.slot as usize];
                c.closing || c.dead
            }
        })
    }

    fn get_write_buffer_size(&self) -> PyResult<usize> {
        with(|r| {
            if r.conn_live(self.slot, self.gn) {
                r.conns[self.slot as usize].qbytes
            } else {
                0
            }
        })
    }

    fn pause_reading(&self) -> PyResult<()> {
        with(|r| {
            if !r.conn_live(self.slot, self.gn) {
                return;
            }
            let multishot = r.cfg.multishot;
            let c = &mut r.conns[self.slot as usize];
            c.paused = true;
            //: a multishot receive keeps producing data, so it has to be cancelled
            if multishot && c.recv_armed && !c.cancel_sent {
                c.cancel_sent = true;
                c.inflight += 1;
                let (gn, slot) = (c.gn, self.slot);
                r.sqe(Sqe {
                    opcode: OP_ASYNC_CANCEL,
                    fd: -1,
                    addr: tag(T_RECV, gn, slot),
                    user_data: tag(T_CANCEL, gn, slot),
                    ..Default::default()
                });
            }
        })
    }

    fn resume_reading(&self) -> PyResult<()> {
        with(|r| {
            if r.conn_live(self.slot, self.gn) {
                r.conns[self.slot as usize].paused = false;
                r.arm_recv(self.slot);
            }
        })
    }
}

/// A group of listening sockets served by one factory.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct UringServer {
    first: usize,
    count: usize,
}

impl UringServer {
    fn each(&self, f: impl Fn(&mut Listener)) -> PyResult<()> {
        with(|r| {
            for l in &mut r.listeners[self.first..self.first + self.count] {
                f(l);
            }
            r.sync_accepts();
        })
    }
}

#[pymethods]
impl UringServer {
    /// Stop accepting for good. Connections already accepted stay open.
    fn close(&self) -> PyResult<()> {
        self.each(|l| l.closed = true)
    }

    fn pause(&self) -> PyResult<()> {
        self.each(|l| l.wanted = false)
    }

    fn resume(&self) -> PyResult<()> {
        self.each(|l| l.wanted = true)
    }
}

/// The ring of the current-thread runtime. Create it on the runtime thread.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct Uring;

#[pymethods]
impl Uring {
    #[new]
    #[pyo3(signature = (
        entries = 4096, cq_entries = 65536, buffers = 4096, buffer_size = 1024, multishot = false,
        defer_taskrun = true, max_connections = 60_000, accept_depth = 64, headroom = 2048, resume_gap = None,
        high_water = 262_144, low_water = 65_536, cqe_budget = 4096, wait_min = 1, idle_timeout = None
    ))]
    fn new(
        py: Python<'_>,
        entries: u32,
        cq_entries: u32,
        buffers: u32,
        buffer_size: u32,
        multishot: bool,
        defer_taskrun: bool,
        max_connections: u32,
        accept_depth: u32,
        headroom: u32,
        resume_gap: Option<u32>,
        high_water: usize,
        low_water: usize,
        cqe_budget: usize,
        wait_min: u32,
        idle_timeout: Option<f64>,
    ) -> PyResult<Self> {
        if active() {
            return Err(PyRuntimeError::new_err("this thread already has an io_uring transport"));
        }
        if max_connections == 0 || !entries.is_power_of_two() || low_water > high_water || wait_min == 0 {
            return Err(PyValueError::new_err("invalid io_uring transport settings"));
        }
        let idle_timeout = match idle_timeout {
            None => None,
            Some(s) if s.is_finite() && s > 0.0 => Some(Duration::from_secs_f64(s)),
            Some(_) => return Err(PyValueError::new_err("idle_timeout must be a positive number of seconds")),
        };
        let runtime = crate::get_runtime(py)?.get();
        let mio_fd = runtime.current_thread_io_fd().ok_or_else(|| {
            PyRuntimeError::new_err("the io_uring transport needs the running current-thread runtime; call it from a coroutine")
        })?;
        let raw = Raw::open(&Options {
            entries,
            cq_entries,
            defer_taskrun,
        })
        .map_err(io_err)?;
        let bufs = BufRing::new(raw.fd, buffers, buffer_size, BGID).map_err(io_err)?;
        let slots = max_connections + headroom;
        let cfg = Config {
            multishot,
            max_connections,
            accept_depth,
            resume_gap: resume_gap.unwrap_or_else(|| (max_connections / 16).clamp(1, 256)),
            high_water,
            low_water,
            cqe_budget,
            wait_min,
            idle_timeout,
        };
        let mut conns = Vec::new();
        conns.resize_with(slots as usize, Conn::default);
        let mut inner = Box::new(Inner {
            raw,
            bufs,
            cfg,
            mio_fd,
            mio_armed: false,
            mio_pending: false,
            conns,
            free: (0..slots).rev().collect(),
            open: 0,
            listeners: Vec::new(),
            accept_paused: false,
            accept_retry_at: None,
            backlog: VecDeque::new(),
            starved: Vec::new(),
            notes: Vec::new(),
            graveyard: Vec::new(),
            acceptors: Vec::new(),
            now: Instant::now(),
            sweep_at: idle_timeout.map(|t| Instant::now() + (t / 4).clamp(Duration::from_millis(5), Duration::from_secs(5))),
            stats: Stats::default(),
        });
        inner.arm_mio();
        RING.with(|cell| *cell.borrow_mut() = Some(inner));
        ACTIVE.with(|a| a.set(true));
        Ok(Self)
    }

    /// Accept on already listening sockets. `factory(transport)` returns the protocol.
    fn serve(&self, sockets: &Bound<'_, PyAny>, factory: Py<PyAny>) -> PyResult<UringServer> {
        let py = sockets.py();
        let mut listeners = Vec::new();
        for sock in sockets.try_iter()? {
            let sock = sock?;
            let fd: RawFd = sock.call_method0("fileno")?.extract()?;
            listeners.push(Listener {
                fd,
                _sock: sock.unbind(),
                kind: Kind::Proto(factory.clone_ref(py)),
                wanted: true,
                closed: false,
                inflight: 0,
                cancel_sent: false,
            });
        }
        with(|r| {
            let total = (r.listeners.len() + listeners.len()) as u32 * r.cfg.accept_depth;
            let headroom = r.conns.len() as u32 - r.cfg.max_connections;
            if total > headroom {
                return Err(PyValueError::new_err(format!(
                    "listeners x accept_depth ({total}) must not exceed headroom ({headroom}): that many accepts can land after the cap is reached"
                )));
            }
            let first = r.listeners.len();
            let count = listeners.len();
            r.listeners.extend(listeners);
            r.sync_accepts();
            Ok(UringServer { first, count })
        })?
    }

    /// Accept on already listening sockets and hand each connection to a coroutine as a
    /// stream: `await acceptor.accept()` returns a `UringStream`.
    fn listen(&self, py: Python<'_>, sockets: &Bound<'_, PyAny>) -> PyResult<UringAcceptor> {
        let mut listeners = Vec::new();
        for sock in sockets.try_iter()? {
            let sock = sock?;
            let fd: RawFd = sock.call_method0("fileno")?.extract()?;
            listeners.push((fd, sock.unbind()));
        }
        let event = Py::new(py, Event::new())?;
        with(|r| {
            let total = (r.listeners.len() + listeners.len()) as u32 * r.cfg.accept_depth;
            let headroom = r.conns.len() as u32 - r.cfg.max_connections;
            if total > headroom {
                return Err(PyValueError::new_err(format!(
                    "listeners x accept_depth ({total}) must not exceed headroom ({headroom}): that many accepts can land after the cap is reached"
                )));
            }
            let index = r.acceptors.len();
            r.acceptors.push(super::Acceptor {
                queue: VecDeque::new(),
                event,
                parked: false,
                closed: false,
            });
            let first = r.listeners.len();
            let count = listeners.len();
            for (fd, sock) in listeners {
                r.listeners.push(Listener {
                    fd,
                    _sock: sock,
                    kind: Kind::Stream(index),
                    wanted: true,
                    closed: false,
                    inflight: 0,
                    cancel_sent: false,
                });
            }
            r.sync_accepts();
            Ok(UringAcceptor { index, first, count })
        })?
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        collect_stats(py)
    }

    fn open_connections(&self) -> PyResult<u32> {
        with(|r| r.open)
    }

    /// Close every connection and release the ring.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        with(|_| ())?;
        shutdown(py);
        Ok(())
    }
}

/// The counters of the ring owned by the calling thread.
#[pyfunction]
pub(crate) fn ring_stats(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    collect_stats(py)
}

fn collect_stats(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
        let (s, open, overflow, backlog) = with(|r| (r.stats.clone(), r.open, r.raw.overflow_count(), r.backlog.len()))?;
        let d = PyDict::new(py);
        d.set_item("enters", s.enters)?;
        d.set_item("blocking_enters", s.blocking_enters)?;
        d.set_item("sqes", s.sqes)?;
        d.set_item("cqes", s.cqes)?;
        d.set_item("cq_accept", s.cq_accept)?;
        d.set_item("cq_recv", s.cq_recv)?;
        d.set_item("cq_send", s.cq_send)?;
        d.set_item("cq_other", s.cq_other)?;
        d.set_item("accepted", s.accepted)?;
        d.set_item("rejected", s.rejected)?;
        d.set_item("closed", s.closed)?;
        d.set_item("enobufs", s.enobufs)?;
        d.set_item("send_short", s.send_short)?;
        d.set_item("overflow_turns", s.overflow_turns)?;
        d.set_item("cq_overflow", overflow)?;
        d.set_item("backlog_pushes", s.backlog_pushes)?;
        d.set_item("backlog", backlog)?;
        d.set_item("accept_pauses", s.accept_pauses)?;
        d.set_item("accept_errors", s.accept_errors)?;
        d.set_item("peak_open", s.peak_open)?;
        d.set_item("mio_wakes", s.mio_wakes)?;
        d.set_item("callback_errors", s.callback_errors)?;
        d.set_item("open", open)?;
        d.set_item("idle_closed", s.idle_closed)?;
        d.set_item("streams_accepted", s.streams_accepted)?;
        with(|r| {
            let used = r.conns.iter().filter(|c| c.used).count();
            let queued: usize = r.conns.iter().map(|c| c.q.len()).sum();
            let ready: usize = r.conns.iter().filter(|c| c.ready.is_some()).count();
            [
                ("slots", r.conns.len()),
                ("slots_used", used),
                ("slots_free", r.free.len()),
                ("starved", r.starved.len()),
                ("notes", r.notes.len()),
                ("graveyard", r.graveyard.len()),
                ("send_queue_entries", queued),
                ("ready_unread", ready),
                ("accept_queue", r.acceptors.iter().map(|a| a.queue.len()).sum()),
            ]
        })?
        .into_iter()
        .try_for_each(|(k, v)| d.set_item(k, v))?;
        Ok(d)
}

fn io_err(err: io::Error) -> PyErr {
    PyOSError::new_err((err.raw_os_error().unwrap_or(0), err.to_string()))
}

pub(crate) fn init_pymodule(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Uring>()?;
    module.add_function(wrap_pyfunction!(ring_stats, module)?)?;
    module.add_class::<Transport>()?;
    module.add_class::<UringServer>()?;
    super::stream::init(module)?;
    let _ = PyList::empty(module.py());
    Ok(())
}
