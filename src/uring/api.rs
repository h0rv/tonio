//! The Python surface: `Uring`, `Transport` and `UringServer`. Every object is a handle into
//! state that lives on the runtime thread, so none of them holds data of its own.
use super::*;
use crate::http::HeadParser;
use stream::UringAcceptor;

/// One HTTP/1 response as the bytes that go out.
pub(super) fn frame<'py>(
    py: Python<'py>,
    status: &Bound<'_, PyBytes>,
    payload: &Bound<'_, PyBytes>,
    close: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let (status, body) = (status.as_bytes(), payload.as_bytes());
    let mut decimal = [0u8; 20];
    let mut n = body.len();
    let mut at = decimal.len();
    loop {
        at -= 1;
        decimal[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    let tail: &[u8] = if close { b"\r\nConnection: close\r\n\r\n" } else { b"\r\n\r\n" };
    let parts = [status, b"\r\nContent-Length: ", &decimal[at..], tail, body];
    let size = parts.iter().try_fold(0usize, |sum, part| sum.checked_add(part.len()));
    let size = size
        .filter(|&n| n <= isize::MAX as usize)
        .ok_or_else(|| PyValueError::new_err("HTTP response too large"))?;
    PyBytes::new_with(py, size, |out| {
        let mut start = 0;
        for part in parts {
            out[start..start + part.len()].copy_from_slice(part);
            start += part.len();
        }
        Ok(())
    })
}

/// Queue bytes on a connection. They are dropped if it is closing or gone.
pub(super) fn queue(slot: u32, gn: u32, data: Py<PyBytes>) -> PyResult<()> {
    // SAFETY: data is a live bytes object.
    let len = unsafe { ffi::PyBytes_Size(data.as_ptr()) as usize };
    if len == 0 {
        return Ok(());
    }
    with(|r| {
        if !r.conn_live(slot, gn) {
            return;
        }
        let high = r.cfg.high_water;
        let c = &mut r.conns[slot as usize];
        if c.closing || c.dead {
            return;
        }
        c.q.push_back(data);
        c.qbytes += len;
        let pause = c.qbytes > high && !c.paused_writes;
        if pause {
            c.paused_writes = true;
            r.notes.push((slot, gn, Note::PauseWriting));
        }
        r.pump_send(slot);
    })
}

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
    fn write(&self, data: Py<PyBytes>) -> PyResult<()> {
        queue(self.slot, self.gn, data)
    }

    /// Queue one HTTP/1 response. The caller supplies the status line and headers without
    /// a trailing CRLF or Content-Length, just as for the Python HTTP writer.
    fn write_http(
        &self,
        py: Python<'_>,
        status: &Bound<'_, PyBytes>,
        payload: &Bound<'_, PyBytes>,
        close: bool,
    ) -> PyResult<()> {
        queue(self.slot, self.gn, frame(py, status, payload, close)?.unbind())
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
                r.cancel_recv(self.slot);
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
        high_water = 262_144, low_water = 65_536, cqe_budget = 4096, wait_min = 1, wait_max = None, idle_timeout = None,
        direct = false, table_size = None, lazy_rings = false, renew_after = 32_768, open_rings = false,
        newest_first = 0, overdue = 8.0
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
        wait_max: Option<f64>,
        idle_timeout: Option<f64>,
        direct: bool,
        table_size: Option<u32>,
        lazy_rings: bool,
        renew_after: u32,
        open_rings: bool,
        newest_first: usize,
        overdue: f64,
    ) -> PyResult<Self> {
        if active() {
            return Err(PyRuntimeError::new_err("this thread already has an io_uring transport"));
        }
        if max_connections == 0 || !entries.is_power_of_two() || low_water > high_water || wait_min == 0 {
            return Err(PyValueError::new_err("invalid io_uring transport settings"));
        }
        if cqe_budget == 0 {
            return Err(PyValueError::new_err("cqe_budget must be positive"));
        }
        if lazy_rings && !defer_taskrun {
            return Err(PyValueError::new_err("lazy_rings needs defer_taskrun"));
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
        let slots = max_connections + headroom;
        let overdue = Duration::try_from_secs_f64(overdue)
            .map_err(|_| PyValueError::new_err("overdue must be a number of seconds, zero or more"))?;
        let bounded = wait_min > 1 && wait_max.is_some();
        let (table, nrings) = if direct {
            if !defer_taskrun {
                return Err(PyValueError::new_err(
                    "direct descriptors need defer_taskrun: the extra rings are woken through their eventfd, which only deferred work signals",
                ));
            }
            let soft = nofile_soft().map_err(io_err)?;
            let table = table_size.unwrap_or_else(|| soft.min(1 << 20));
            if table < 1 || table > 1 << 20 {
                return Err(PyValueError::new_err("table_size must be between 1 and 1048576"));
            }
            if table > soft {
                return Err(PyValueError::new_err(format!(
                    "table_size {table} is above the soft RLIMIT_NOFILE ({soft}); the kernel refuses a fixed-file table larger than that, so lower table_size and let more rings carry the connections"
                )));
            }
            if table < accept_depth.max(1) * 2 {
                return Err(PyValueError::new_err("table_size must be at least twice accept_depth"));
            }
            let nrings = slots.div_ceil(table);
            if nrings > MAX_RINGS {
                return Err(PyValueError::new_err(format!(
                    "{slots} connection slots need {nrings} rings of {table} entries, and at most {MAX_RINGS} are allowed"
                )));
            }
            (table, nrings)
        } else {
            (0, 1)
        };
        let ring = RingOptions {
            raw: Options {
                entries,
                cq_entries,
                defer_taskrun,
                taskrun_flag: lazy_rings,
            },
            buffers,
            buffer_size,
            table,
            wakes: !bounded,
        };
        //: with open_rings all of them, otherwise more rings are opened when connections need them
        let first = if open_rings { nrings as usize } else { 1 };
        let rings = (0..first)
            .map(|k| RingState::open(&ring, direct, k).map_err(io_err))
            .collect::<PyResult<Vec<_>>>()?;
        let cfg = Config {
            multishot,
            max_connections,
            accept_depth,
            resume_gap: resume_gap.unwrap_or_else(|| (max_connections / 16).clamp(1, 256)),
            high_water,
            low_water,
            cqe_budget,
            wait_min,
            wait_max: match wait_max {
                None => None,
                Some(s) if s.is_finite() && s > 0.0 => Some(Duration::from_secs_f64(s)),
                Some(_) => return Err(PyValueError::new_err("wait_max must be a positive number of seconds")),
            },
            idle_timeout,
            renew_after,
            newest_first,
            overdue,
            count_waiting: bounded,
            direct,
            slots,
            max_rings: nrings,
            lazy_rings,
            ring,
        };
        let mut inner = Box::new(Inner {
            rings,
            cfg,
            mio_fd,
            mio_armed: false,
            mio_pending: false,
            conns: Vec::new(),
            free: Vec::new(),
            open: 0,
            listeners: Vec::new(),
            accept_paused: false,
            accept_retry_at: None,
            accept_probing: false,
            ring_retry_at: None,
            starved: Vec::new(),
            ready: VecDeque::new(),
            notes: Vec::new(),
            graveyard: Vec::new(),
            acceptors: Vec::new(),
            now: Instant::now(),
            sweep_at: idle_timeout.map(|t| Instant::now() + (t / 4).clamp(Duration::from_millis(5), Duration::from_secs(5))),
            released: 0,
            renew_due: 0,
            epoch: 0,
            renew_at: None,
            https: Vec::new(),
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
        accept_on(sockets, || Kind::Proto(factory.clone_ref(py)))
    }

    /// Accept on already listening sockets and answer HTTP/1.1 requests. An ordinary request costs one
    /// call, `handler(head, body)`, and its connection owns no Python object. The handler returns
    /// `(status, payload)` as for `Transport.write_http`, or anything else, which goes to
    /// `park(exchange, reply)`. Whoever then has the reply calls `exchange.answer(reply, close)`.
    /// `adopt(transport, busy)` returns a protocol for a connection that needs more, with `busy` true
    /// while a reply is pending. That protocol also needs `answer(reply, close)`. An exception from the
    /// handler that is an instance of `expected` closes the connection without a traceback.
    #[pyo3(signature = (sockets, *, parser, handler, adopt, park, expected))]
    fn serve_http(
        &self,
        sockets: &Bound<'_, PyAny>,
        parser: Py<HeadParser>,
        handler: Py<PyAny>,
        adopt: Py<PyAny>,
        park: Py<PyAny>,
        expected: Py<PyAny>,
    ) -> PyResult<UringServer> {
        let http = Rc::new(native::Http { parser, handler, adopt, park, expected });
        let index = with(|r| {
            let index = u8::try_from(r.https.len()).map_err(|_| PyValueError::new_err("too many HTTP servers on one ring"))?;
            r.https.push(http.clone());
            Ok::<_, PyErr>(index)
        })??;
        accept_on(sockets, || Kind::Http(index))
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
            let headroom = r.cfg.slots - r.cfg.max_connections;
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
                    per_ring: vec![0; r.rings.len()],
                    cancel_sent: false,
                    waiting: 0,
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

/// Start accepting on listening sockets whose connections all become `kind`.
fn accept_on(sockets: &Bound<'_, PyAny>, kind: impl Fn() -> Kind) -> PyResult<UringServer> {
    let mut listeners = Vec::new();
    for sock in sockets.try_iter()? {
        let sock = sock?;
        let fd: RawFd = sock.call_method0("fileno")?.extract()?;
        listeners.push(Listener {
            fd,
            _sock: sock.unbind(),
            kind: kind(),
            wanted: true,
            closed: false,
            inflight: 0,
            per_ring: Vec::new(),
            cancel_sent: false,
            waiting: 0,
        });
    }
    with(|r| {
        let nrings = r.rings.len();
        for l in &mut listeners {
            l.per_ring = vec![0; nrings];
        }
        let total = (r.listeners.len() + listeners.len()) as u32 * r.cfg.accept_depth;
        let headroom = r.cfg.slots - r.cfg.max_connections;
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

/// The counters of the ring owned by the calling thread.
#[pyfunction]
pub(crate) fn ring_stats(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    collect_stats(py)
}

fn collect_stats(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
        let (s, open, overflow, backlog) = with(|r| {
            (
                r.stats.clone(),
                r.open,
                r.rings.iter().map(|g| g.raw.overflow_count()).sum::<u32>(),
                r.rings.iter().map(|g| g.backlog.len()).sum::<usize>(),
            )
        })?;
        let d = PyDict::new(py);
        d.set_item("enters", s.enters)?;
        d.set_item("blocking_enters", s.blocking_enters)?;
        d.set_item("other_enters", s.other_enters)?;
        d.set_item("skipped_enters", s.skipped_enters)?;
        d.set_item("sqes", s.sqes)?;
        d.set_item("cqes", s.cqes)?;
        d.set_item("cq_accept", s.cq_accept)?;
        d.set_item("cq_recv", s.cq_recv)?;
        d.set_item("cq_send", s.cq_send)?;
        d.set_item("cq_other", s.cq_other)?;
        d.set_item("renewed", s.renewed)?;
        d.set_item("accepted", s.accepted)?;
        d.set_item("rejected", s.rejected)?;
        d.set_item("closed", s.closed)?;
        d.set_item("enobufs", s.enobufs)?;
        d.set_item("http_direct", s.http_direct)?;
        d.set_item("http_adopted", s.http_adopted)?;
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
                ("slots", r.cfg.slots as usize),
                ("slots_used", used),
                ("slots_free", r.cfg.slots as usize - r.conns.len() + r.free.len()),
                ("starved", r.starved.len()),
                ("notes", r.notes.len()),
                ("graveyard", r.graveyard.len()),
                ("send_queue_entries", queued),
                ("ready_unread", ready),
                ("accept_queue", r.acceptors.iter().map(|a| a.queue.len()).sum()),
                ("rings", r.rings.len()),
                ("table_slots", r.rings.iter().map(|g| g.table as usize).sum()),
                ("table_used", r.rings.iter().map(|g| g.used as usize).sum()),
            ]
        })?
        .into_iter()
        .try_for_each(|(k, v)| d.set_item(k, v))?;
        Ok(d)
}

/// The soft RLIMIT_NOFILE, which bounds a fixed-file table.
fn nofile_soft() -> io::Result<u32> {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: rl is valid storage for getrlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut rl) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(rl.rlim_cur.min(u32::MAX as libc::rlim_t) as u32)
}

fn io_err(err: io::Error) -> PyErr {
    PyOSError::new_err((err.raw_os_error().unwrap_or(0), err.to_string()))
}

pub(crate) fn init_pymodule(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Uring>()?;
    module.add_function(wrap_pyfunction!(ring_stats, module)?)?;
    module.add_class::<Transport>()?;
    module.add_class::<UringServer>()?;
    module.add_class::<native::HttpExchange>()?;
    super::stream::init(module)?;
    let _ = PyList::empty(module.py());
    Ok(())
}
