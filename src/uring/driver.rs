//! The wait step of a loop turn and the completion handlers. Handlers take short borrows of
//! the ring state and never hold one across a call into Python.
use super::*;
use raw::{enter_raw, submit_raw};

/// Run `f` on the ring state. Only the driver calls this, and never from inside another
/// `inner` call, so the borrow cannot fail.
pub(super) fn inner<R>(f: impl FnOnce(&mut Inner) -> R) -> R {
    RING.with(|cell| {
        let mut guard = cell.try_borrow_mut().expect("io_uring state borrowed twice");
        f(guard.as_mut().expect("io_uring state missing"))
    })
}

pub(super) fn report(py: Python<'_>, err: PyErr) {
    inner(|r| r.stats.callback_errors += 1);
    err.print(py);
}

fn drain_graveyard() {
    let dead = inner(|r| std::mem::take(&mut r.graveyard));
    drop(dead);
}

fn call_one(py: Python<'_>, f: &Py<PyAny>, arg: *mut ffi::PyObject) -> PyResult<()> {
    // SAFETY: both pointers are live objects. The call borrows them and returns a new reference.
    unsafe {
        let res = ffi::PyObject_CallOneArg(f.as_ptr(), arg);
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        ffi::Py_DECREF(res);
    }
    Ok(())
}

/// One loop-turn wait. Submits everything queued, waits for completions up to `timeout`
/// (`None` waits without limit), runs their handlers and reports whether the runtime's
/// epoll descriptor needs a nonblocking drain.
pub(crate) fn wait(py: Python<'_>, timeout: Option<Duration>) -> io::Result<bool> {
    let delivered = deliver_notes(py);
    struct Prep {
        fd: RawFd,
        to_submit: u32,
        min_complete: u32,
        ns: Option<u64>,
        skip: bool,
    }
    let lazy = inner(|r| {
        if let Some(t) = r.accept_retry_at
            && Instant::now() >= t
        {
            r.accept_retry_at = None;
            r.sync_accepts();
        }
        if !r.mio_armed {
            r.arm_mio();
        }
        for k in 1..r.rings.len() {
            if !r.rings[k].wake_armed && r.rings[k].efd >= 0 {
                r.arm_wake(k);
            }
        }
        r.cfg.lazy_rings
    });
    //: Collect first so ready work on any ring prevents a blocking wait on ring 0.
    if lazy {
        enter_others();
    }
    let prep = inner(|r| {
        let mut overflowed = false;
        let mut others = false;
        for k in 0..r.rings.len() {
            r.refill_from_backlog(k);
            let ring = &r.rings[k];
            ring.raw.publish();
            overflowed |= ring.raw.cq_overflowed();
            others |= !ring.backlog.is_empty();
            if k > 0 {
                //: A partial submit or new deferred work needs another pass. Never wait
                //  for a fuller batch on ring 0 with completions ready on another ring.
                others |= ring.raw.pending() > 0
                    || ring.raw.cq_ready()
                    || if lazy { ring.raw.taskrun_pending() } else { ring.wake };
            }
        }
        if overflowed {
            r.stats.overflow_turns += 1;
        }
        let busy = delivered
            || timeout == Some(Duration::ZERO)
            || r.rings[0].raw.cq_ready()
            || r.mio_pending
            || others
            || !r.starved.is_empty()
            || !r.ready.is_empty()
            || overflowed;
        let limit = match (timeout, r.timeout()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let limit = match (limit, r.sweep_at) {
            (Some(a), Some(at)) => Some(a.min(at.saturating_duration_since(Instant::now()))),
            (None, Some(at)) => Some(at.saturating_duration_since(Instant::now())),
            (a, None) => a,
        };
        let limit = match (limit, r.cfg.wait_max) {
            (Some(a), Some(b)) if r.cfg.wait_min > 1 => Some(a.min(b)),
            (None, Some(b)) if r.cfg.wait_min > 1 => Some(b),
            (a, _) => a,
        };
        r.stats.enters += 1;
        let first = &r.rings[0].raw;
        let to_submit = first.pending();
        //: with nothing to submit and no deferred work flagged, an enter that does not wait
        //  could only find what is already in the completion queue
        let skip = lazy && busy && to_submit == 0 && !first.taskrun_pending() && !first.cq_overflowed();
        if skip {
            r.stats.skipped_enters += 1;
        }
        Prep {
            fd: first.fd,
            to_submit,
            min_complete: if busy { 0 } else { r.cfg.wait_min },
            ns: if busy { None } else { limit.map(|d| d.as_nanos().max(1) as u64) },
            skip,
        }
    });
    // Submit to the other rings before a blocking wait so their eventfds can wake ring 0.
    // On a nonblocking pass the collection below already enters every occupied ring.
    if !lazy && prep.min_complete > 0 {
        enter_others();
    }
    let result = if prep.skip {
        Ok(())
    } else if prep.min_complete > 0 {
        inner(|r| r.stats.blocking_enters += 1);
        py.detach(|| enter_raw(prep.fd, prep.to_submit, prep.min_complete, prep.ns))
    } else {
        enter_raw(prep.fd, prep.to_submit, 0, None)
    };
    if let Err(err) = &result {
        match err.raw_os_error() {
            Some(libc::EINTR | libc::ETIME | libc::EBUSY | libc::EAGAIN) => {}
            _ => return result.map(|()| false),
        }
    }

    inner(|r| {
        if r.cfg.idle_timeout.is_some() {
            r.now = Instant::now();
            r.sweep_idle();
        }
    });
    //: these accepts finish inside the submit, so the drains below already see the connections
    if inner(|r| r.cfg.count_waiting && r.accept_waiting()) {
        for k in 0..inner(|r| r.rings.len()) {
            submit_now(k);
        }
    }
    let budget = inner(|r| r.cfg.cqe_budget);
    drain(py, 0, budget);
    if lazy {
        for k in 1..inner(|r| r.rings.len()) {
            if inner(|r| r.rings[k].raw.cq_ready()) {
                drain(py, k, budget);
            }
        }
    } else if enter_others() {
        //: ring 0's completions may have raised a wakeup flag for another ring
        for k in 1..inner(|r| r.rings.len()) {
            drain(py, k, budget);
        }
    }
    for n in 0..inner(|r| r.cfg.newest_first) {
        let Some((cqe, ring, data, later)) = inner(|r| r.take_ready(n)) else { break };
        for (cqe, data) in std::iter::once((cqe, data)).chain(later) {
            recv_done(py, cqe, cqe.user_data as u32, (cqe.user_data >> 32) as u32 & 0xFF_FFFF, ring, data);
        }
    }
    inner(|r| {
        let half = r.rings[0].bufs.count() as usize / 2;
        //: bounded so that a burst cannot dry the buffers again
        let take = r.starved.len().min(half);
        let again: Vec<_> = r.starved.drain(..take).collect();
        for (slot, gn) in again {
            if r.conns[slot as usize].gn & 0xFF_FFFF == gn {
                r.arm_recv(slot);
            }
        }
        r.renew_receives();
    });
    deliver_notes(py);
    drain_graveyard();
    Ok(inner(|r| std::mem::take(&mut r.mio_pending)))
}

/// Enter every ring after the first that has work, without blocking. Returns whether any
/// ring was entered. A lazy ring has work when it holds entries to submit, completions or
/// an overflow, or when the kernel has flagged deferred work for it. Otherwise a ring is
/// entered on every pass while it holds connections or accepts.
fn enter_others() -> bool {
    let todo: Vec<(RawFd, u32)> = inner(|r| {
        let lazy = r.cfg.lazy_rings;
        let mut v = Vec::new();
        for k in 1..r.rings.len() {
            r.refill_from_backlog(k);
            let ring = &mut r.rings[k];
            ring.raw.publish();
            let work = ring.raw.pending() > 0
                || ring.raw.cq_ready()
                || ring.raw.cq_overflowed()
                || if lazy {
                    ring.raw.taskrun_pending()
                } else {
                    //: a ring that holds connections is entered on every pass, so its completions never
                    //  depend on the eventfd alone. The eventfd still ends a blocking wait on ring 0.
                    ring.wake || ring.used > 0 || ring.accepts > 0
                };
            ring.wake = false;
            if work {
                v.push((ring.raw.fd, ring.raw.pending()));
            }
        }
        r.stats.other_enters += v.len() as u64;
        v
    });
    let any = !todo.is_empty();
    for (fd, n) in todo {
        //: EBUSY means completions are waiting, and the drain below takes them
        let _ = enter_raw(fd, n, 0, None);
    }
    any
}

/// Submit a ring's entries now. Their completions wait for a drain.
fn submit_now(ring: usize) {
    let todo = inner(|r| {
        r.refill_from_backlog(ring);
        let raw = &r.rings[ring].raw;
        if raw.pending() == 0 {
            return None;
        }
        raw.publish();
        Some((raw.fd, raw.pending()))
    });
    if let Some((fd, n)) = todo {
        //: entries the kernel refuses stay queued for the enter that ends the pass
        let _ = submit_raw(fd, n);
    }
}

/// Take up to `budget` completions of one ring and run their handlers.
fn drain(py: Python<'_>, ring: usize, budget: usize) {
    let mut handled = 0usize;
    let hold = inner(|r| r.cfg.newest_first > 0);
    let mut batch = [Cqe {
        user_data: 0,
        res: 0,
        flags: 0,
    }; 256];
    while handled < budget {
        let n = inner(|r| {
            let mut n = 0;
            let take = batch.len().min(budget - handled);
            while n < take {
                match r.rings[ring].raw.peek() {
                    Some(c) => {
                        batch[n] = c;
                        n += 1;
                    }
                    None => break,
                }
            }
            r.rings[ring].raw.release_cq();
            r.stats.cqes += n as u64;
            n
        });
        if n == 0 {
            break;
        }
        handled += n;
        for (i, cqe) in batch[..n].iter().enumerate() {
            inner(|r| r.prefetch(&batch[..n], i));
            if hold && cqe.user_data >> 56 == T_RECV && inner(|r| r.keep(py, *cqe, ring)) {
                continue;
            }
            dispatch(py, *cqe, ring);
        }
        inner(|r| r.rings[ring].bufs.publish());
    }
    inner(|r| r.rings[ring].bufs.publish());
}

/// The runtime read fewer events than its buffer holds, or exactly as many.
pub(crate) fn mio_more(more: bool) {
    inner(|r| r.mio_pending |= more);
}

fn dispatch(py: Python<'_>, cqe: Cqe, ring: usize) {
    let op = cqe.user_data >> 56;
    let slot = cqe.user_data as u32;
    let gn = (cqe.user_data >> 32) as u32 & 0xFF_FFFF;
    match op {
        T_RECV => recv_done(py, cqe, slot, gn, ring, None),
        T_SEND => send_done(cqe, slot, gn),
        T_ACCEPT => accept_done(py, cqe, slot, ring),
        T_CLOSE | T_SHUTDOWN | T_CANCEL => inner(|r| {
            r.stats.cq_other += 1;
            if op == T_CLOSE && slot == u32::MAX {
                //: a direct descriptor closed without a connection: its table slot is free
                r.release_slot(ring);
                return;
            }
            if slot as usize >= r.conns.len() || !r.conn_live(slot, gn) {
                return;
            }
            let c = &mut r.conns[slot as usize];
            c.inflight -= 1;
            // Any close result ends the descriptor's life, except a chain cancelled by a
            // failed send, which the send handler re-issues.
            if op == T_CLOSE && cqe.res != -libc::ECANCELED {
                let first = !c.fd_closed;
                let owner = c.ring as usize;
                c.fd_closed = true;
                if first && r.cfg.direct {
                    r.release_slot(owner);
                }
            }
            r.maybe_free(slot);
        }),
        T_RWAKE => inner(|r| {
            r.stats.mio_wakes += 1;
            let ring = &mut r.rings[slot as usize];
            ring.wake = true;
            if cqe.flags & CQE_F_MORE == 0 {
                ring.wake_armed = false;
            }
        }),
        T_MIO => inner(|r| {
            r.stats.mio_wakes += 1;
            if cqe.flags & CQE_F_MORE == 0 {
                r.mio_armed = false;
            }
            r.mio_pending = true;
        }),
        _ => {}
    }
}

enum Step {
    Skip,
    Data(*const u8, usize, u16),
    Eof,
    Lost(i32),
}

fn recv_done(py: Python<'_>, cqe: Cqe, slot: u32, gn: u32, ring: usize, data: Option<Py<PyBytes>>) {
    let more = cqe.flags & CQE_F_MORE != 0;
    let bid = (data.is_none() && cqe.flags & CQE_F_BUFFER != 0).then_some((cqe.flags >> 16) as u16);
    let res = cqe.res;
    let step = inner(|r| {
        r.stats.cq_recv += 1;
        if !r.conn_live(slot, gn) {
            if let Some(b) = bid {
                r.rings[ring].bufs.add(b);
            }
            return Step::Skip;
        }
        let c = &mut r.conns[slot as usize];
        if !more {
            c.recv_armed = false;
            c.cancel_sent = false;
            c.inflight -= 1;
        }
        let live = !c.dead && !c.closing;
        let paused = c.paused;
        let stream = c.stream;
        if res > 0 {
            if data.is_some() {
                return if live { Step::Data(std::ptr::null(), 0, 0) } else { Step::Skip };
            }
            let Some(b) = bid else { return Step::Skip };
            if live {
                return Step::Data(r.rings[ring].bufs.get(b, res as usize), res as usize, b);
            }
            r.rings[ring].bufs.add(b);
            return Step::Skip;
        }
        if let Some(b) = bid {
            r.rings[ring].bufs.add(b);
        }
        if res == 0 {
            if live {
                c.eof = true;
                if stream {
                    c.idle_since = None;
                    if c.rd_waiting {
                        r.notes.push((slot, gn, Note::WakeRead));
                    }
                    return Step::Skip;
                }
                return Step::Eof;
            }
            return Step::Skip;
        }
        match -res {
            libc::ENOBUFS => {
                r.stats.enobufs += 1;
                if live && !paused && (!stream || c.rd_waiting) {
                    r.starved.push((slot, gn));
                }
                Step::Skip
            }
            libc::ECANCELED => Step::Skip,
            e if live => Step::Lost(e),
            _ => Step::Skip,
        }
    });
    match step {
        Step::Skip => {}
        Step::Data(ptr, len, bid) => {
            if let Some((http, busy)) = inner(|r| r.http_of(slot)) {
                inner(|r| {
                    if r.cfg.idle_timeout.is_some() {
                        r.conns[slot as usize].idle_since = Some(r.now);
                    }
                });
                let raw = match &data {
                    Some(data) => data.bind(py).as_bytes(),
                    // SAFETY: the kernel filled len bytes and the buffer is not handed back yet.
                    None => unsafe { std::slice::from_raw_parts(ptr, len) },
                };
                let done = !busy && http.serve(py, raw, slot, gn);
                if done || !native::adopt(py, &http, slot, gn) {
                    if data.is_none() {
                        inner(|r| r.rings[ring].bufs.add(bid));
                    }
                    return finish_recv(slot, gn, more, res);
                }
            }
            let bytes = match data {
                Some(data) => data.into_bound(py),
                None => {
                    // SAFETY: the kernel filled len bytes and the buffer is not handed back yet.
                    let bytes = PyBytes::new(py, unsafe { std::slice::from_raw_parts(ptr, len) });
                    inner(|r| r.rings[ring].bufs.add(bid));
                    bytes
                }
            };
            let delivered = inner(|r| {
                let now = r.now;
                let idle = r.cfg.idle_timeout.is_some();
                let c = &mut r.conns[slot as usize];
                if !c.stream {
                    if idle {
                        c.idle_since = Some(now);
                    }
                    return false;
                }
                c.idle_since = None;
                if let Some(old) = c.ready.replace(bytes.clone().unbind()) {
                    r.graveyard.push(old.into_any());
                }
                if c.rd_waiting {
                    r.notes.push((slot, gn, Note::WakeRead));
                }
                true
            });
            if delivered {
                return finish_recv(slot, gn, more, res);
            }
            let f = inner(|r| r.conns[slot as usize].data_fn.as_ref().map(|f| f.clone_ref(py)));
            if let Some(f) = f
                && let Err(err) = call_one(py, &f, bytes.as_ptr())
            {
                report(py, err);
                inner(|r| r.lose(slot, None));
            }
        }
        Step::Eof => {
            let keep = eof_received(py, slot, gn);
            if !keep {
                inner(|r| {
                    if r.conn_live(slot, gn) {
                        r.close_after_flush(slot);
                    }
                });
            }
        }
        Step::Lost(e) => inner(|r| r.lose(slot, Some(e))),
    }
    finish_recv(slot, gn, more, res);
}

/// Re-arm a callback connection's receive and free the slot if this was its last entry.
/// A stream is armed again only when a coroutine asks for more, or still waits after a cancelled receive.
fn finish_recv(slot: u32, gn: u32, more: bool, res: i32) {
    inner(|r| {
        if r.conn_live(slot, gn) {
            let stream = r.conns[slot as usize].stream;
            if !more && (res == -libc::ECANCELED || !stream && res > 0) {
                r.arm_recv(slot);
            }
            r.maybe_free(slot);
        }
    });
}

/// Returns true if the protocol wants to keep the half-closed connection.
fn eof_received(py: Python<'_>, slot: u32, gn: u32) -> bool {
    //: a pending reply still goes out, and the protocol closes after it
    if let Some((http, true)) = inner(|r| r.conn_live(slot, gn).then(|| r.http_of(slot)).flatten())
        && !native::adopt(py, &http, slot, gn)
    {
        return true;
    }
    let proto = inner(|r| r.conn_live(slot, gn).then(|| r.conns[slot as usize].proto.as_ref().map(|p| p.clone_ref(py))).flatten());
    let Some(proto) = proto else { return false };
    let Ok(method) = proto.bind(py).getattr("eof_received") else {
        return false;
    };
    match method.call0() {
        Ok(v) => v.is_truthy().unwrap_or(false),
        Err(err) => {
            report(py, err);
            inner(|r| r.lose(slot, None));
            true
        }
    }
}

fn send_done(cqe: Cqe, slot: u32, gn: u32) {
    inner(|r| {
        r.stats.cq_send += 1;
        if !r.conn_live(slot, gn) {
            return;
        }
        let res = cqe.res;
        let c = &mut r.conns[slot as usize];
        c.sending = false;
        c.inflight -= 1;
        if c.dead {
            if let Some(b) = c.q.pop_front() {
                r.graveyard.push(b.into_any());
            }
            r.maybe_free(slot);
            return;
        }
        if res <= 0 {
            // A failed send cancels what was linked behind it.
            c.chain_sent = false;
            r.lose(slot, Some(if res < 0 { -res } else { libc::EPIPE }));
            r.maybe_free(slot);
            return;
        }
        c.off += res as usize;
        // SAFETY: the front of the queue is a live bytes object.
        let front = unsafe { ffi::PyBytes_Size(c.q.front().expect("send without data").as_ptr()) as usize };
        if c.off >= front {
            c.off = 0;
            c.qbytes -= front;
            if let Some(b) = c.q.pop_front() {
                r.graveyard.push(b.into_any());
            }
        } else {
            r.stats.send_short += 1;
            c.chain_sent = false;
        }
        let c = &mut r.conns[slot as usize];
        if r.cfg.idle_timeout.is_some() && !c.stream {
            c.idle_since = Some(r.now);
        }
        if c.paused_writes && c.qbytes <= r.cfg.low_water {
            c.paused_writes = false;
            let gn = c.gn;
            r.notes.push((slot, gn, Note::ResumeWriting));
        }
        if c.wr_waiting && c.qbytes <= r.cfg.low_water {
            let gn = c.gn;
            r.notes.push((slot, gn, Note::WakeWrite));
        }
        if !c.q.is_empty() {
            r.pump_send(slot);
        } else if c.closing {
            r.finish_graceful(slot);
        }
        r.maybe_free(slot);
    });
}

fn accept_done(py: Python<'_>, cqe: Cqe, li: u32, ring: usize) {
    let more = cqe.flags & CQE_F_MORE != 0;
    let res = cqe.res;
    let fd = inner(|r| {
        r.stats.cq_accept += 1;
        let l = &mut r.listeners[li as usize];
        if !more {
            l.inflight -= 1;
            l.per_ring[ring] = l.per_ring[ring].saturating_sub(1);
            l.cancel_sent = false;
            if r.cfg.direct {
                r.rings[ring].accepts = r.rings[ring].accepts.saturating_sub(1);
            }
        }
        let mut accepted = None;
        if res >= 0 {
            if r.cfg.direct {
                r.rings[ring].used += 1;
            }
            r.accept_probing = false;
            accepted = Some(res);
        } else {
            match -res {
                libc::ECANCELED | libc::ECONNABORTED | libc::EINTR | libc::EAGAIN => {}
                err => {
                    //: out of descriptors or memory, or something unexpected: try again later
                    r.stats.accept_errors += 1;
                    if r.stats.accept_errors.is_power_of_two() {
                        eprintln!(
                            "tonio: accept failed on ring {ring}: {} (failure {})",
                            io::Error::from_raw_os_error(err),
                            r.stats.accept_errors
                        );
                    }
                    //: the kernel found no free slot, so our count of this ring was too low
                    if r.cfg.direct && err == libc::ENFILE {
                        r.rings[ring].used = r.rings[ring].table;
                    }
                    r.accept_probing = true;
                    r.accept_retry_at = Some(Instant::now() + RETRY_ACCEPT_AFTER);
                }
            }
        }
        if !more && !r.cfg.count_waiting {
            r.sync_accepts();
        }
        accepted
    });
    if let Some(fd) = fd {
        new_connection(py, li, fd, ring);
    }
}

fn new_connection(py: Python<'_>, li: u32, fd: RawFd, ring: usize) {
    let made = inner(|r| {
        let Some(slot) = r.next_slot() else {
            //: the spare slots are gone: this is the one case where a client is reset
            r.stats.rejected += 1;
            return None;
        };
        r.stats.accepted += 1;
        let c = &mut r.conns[slot as usize];
        c.used = true;
        c.fd = fd;
        c.ring = ring as u8;
        let gn = c.gn;
        r.open += 1;
        r.stats.peak_open = r.stats.peak_open.max(r.open as u64);
        if r.open >= r.cfg.max_connections && !r.accept_paused {
            r.accept_paused = true;
            r.stats.accept_pauses += 1;
            r.sync_accepts();
        }
        if r.cfg.idle_timeout.is_some() {
            r.conns[slot as usize].idle_since = Some(r.now);
        }
        let target = match &r.listeners[li as usize].kind {
            Kind::Proto(f) => Target::Proto(f.clone_ref(py)),
            Kind::Stream(a) => Target::Stream(*a),
            Kind::Http(i) => Target::Http(*i),
        };
        Some((slot, gn, target))
    });
    let Some((slot, gn, target)) = made else {
        if inner(|r| r.cfg.direct) {
            inner(|r| {
                r.push_group(
                    ring,
                    &[Sqe {
                        opcode: OP_CLOSE,
                        file_index: fd + 1,
                        user_data: tag(T_CLOSE, 0, u32::MAX),
                        ..Default::default()
                    }],
                );
            });
        } else {
            // SAFETY: fd is a socket this call owns.
            unsafe { libc::close(fd) };
        }
        return;
    };
    let factory = match target {
        Target::Proto(f) => f,
        Target::Stream(a) => return new_stream(py, a, slot, gn),
        Target::Http(i) => {
            return inner(|r| {
                let c = &mut r.conns[slot as usize];
                c.data_to = DataTo::Http;
                c.http = i;
                r.arm_recv(slot);
            });
        }
    };
    if attach(py, |t| factory.bind(py).call1((t,)), slot, gn) {
        inner(|r| r.arm_recv(slot));
    }
}

/// Make the transport and the protocol of a connection. On failure the connection is closed.
pub(super) fn attach<'py>(
    py: Python<'py>,
    make: impl FnOnce(&Py<Transport>) -> PyResult<Bound<'py, PyAny>>,
    slot: u32,
    gn: u32,
) -> bool {
    let transport = match Py::new(py, Transport { slot, gn }) {
        Ok(t) => t,
        Err(err) => {
            report(py, err);
            abandon(slot);
            return false;
        }
    };
    let proto = (|| {
        let proto = make(&transport)?;
        let data_fn = proto.getattr("data_received")?;
        Ok::<_, PyErr>((proto.unbind(), data_fn.unbind()))
    })();
    match proto {
        Ok((proto, data_fn)) => {
            inner(|r| {
                let c = &mut r.conns[slot as usize];
                c.proto = Some(proto);
                c.data_fn = Some(data_fn);
                c.transport = Some(transport);
            });
            true
        }
        Err(err) => {
            report(py, err);
            abandon(slot);
            false
        }
    }
}

enum Target {
    Proto(Py<PyAny>),
    Stream(usize),
    Http(u8),
}

/// Hand a new connection to the coroutine that accepts streams.
fn new_stream(py: Python<'_>, acceptor: usize, slot: u32, gn: u32) {
    let flags = Arc::new(StreamFlags::default());
    let stream = Py::new(
        py,
        UringStream {
            slot,
            gn,
            flags: flags.clone(),
        },
    );
    match stream {
        Ok(stream) => {
            let wake = inner(|r| {
                let c = &mut r.conns[slot as usize];
                c.stream = true;
                c.flags = Some(flags);
                r.stats.streams_accepted += 1;
                let a = &mut r.acceptors[acceptor];
                a.queue.push_back(stream);
                std::mem::take(&mut a.parked).then(|| a.event.clone_ref(py))
            });
            if let Some(event) = wake {
                event.get().set(py);
            }
        }
        Err(err) => {
            report(py, err);
            abandon(slot);
        }
    }
}

/// Close a connection whose protocol never existed.
fn abandon(slot: u32) {
    inner(|r| {
        let c = &mut r.conns[slot as usize];
        if c.sending || !c.q.is_empty() {
            return r.lose(slot, None);
        }
        c.lost_queued = true;
        c.lost_done = true;
        c.dead = true;
        c.closing = true;
        r.start_close_chain(slot);
    });
}

/// Deliver queued `connection_lost`, `pause_writing` and `resume_writing` calls. They run
/// at turn boundaries, never inside the call that caused them.
fn deliver_notes(py: Python<'_>) -> bool {
    let mut any = false;
    loop {
        let notes = inner(|r| std::mem::take(&mut r.notes));
        if notes.is_empty() {
            return any;
        }
        any = true;
        for (slot, gn, note) in notes {
            if let Note::WakeRead | Note::WakeWrite = note {
                wake(py, slot, gn, matches!(note, Note::WakeRead));
                continue;
            }
            if let Note::PauseWriting = note
                && let Some((http, _)) = inner(|r| r.conn_live(slot, gn).then(|| r.http_of(slot)).flatten())
            {
                native::adopt(py, &http, slot, gn);
            }
            let proto = inner(|r| r.conn_live(slot, gn).then(|| r.conns[slot as usize].proto.as_ref().map(|p| p.clone_ref(py))).flatten());
            if let Some(proto) = &proto {
                let bound = proto.bind(py);
                let result = match &note {
                    Note::Lost(errno) => match bound.getattr("connection_lost") {
                        Ok(f) => {
                            let arg = match errno {
                                None => py.None(),
                                Some(e) => PyErr::from(io::Error::from_raw_os_error(*e)).value(py).clone().into_any().unbind(),
                            };
                            f.call1((arg,)).map(drop)
                        }
                        Err(_) => Ok(()),
                    },
                    Note::PauseWriting => optional(bound, "pause_writing"),
                    Note::ResumeWriting => optional(bound, "resume_writing"),
                    Note::WakeRead | Note::WakeWrite => Ok(()),
                };
                if let Err(err) = result {
                    report(py, err);
                }
            }
            if matches!(note, Note::Lost(_)) {
                inner(|r| {
                    if r.conn_live(slot, gn) {
                        r.conns[slot as usize].lost_done = true;
                        r.maybe_free(slot);
                    }
                });
            }
        }
        drain_graveyard();
    }
}

/// Wake the coroutine parked in recv or send_all, if there still is one.
fn wake(py: Python<'_>, slot: u32, gn: u32, read: bool) {
    let event = inner(|r| {
        if !r.conn_live(slot, gn) {
            return None;
        }
        let c = &r.conns[slot as usize];
        let (parked, event) = if read { (c.rd_waiting, &c.revent) } else { (c.wr_waiting, &c.wevent) };
        event.as_ref().filter(|_| parked).map(|e| e.clone_ref(py))
    });
    if let Some(event) = event {
        event.get().set(py);
    }
}

fn optional(proto: &Bound<'_, PyAny>, name: &str) -> PyResult<()> {
    match proto.getattr(name) {
        Ok(f) => f.call0().map(drop),
        Err(_) => Ok(()),
    }
}

/// Close every connection and listener, wait for the kernel to return every entry, and
/// release the ring. Runs on the owner thread when the runtime stops or the user closes it.
pub(crate) fn shutdown(py: Python<'_>) {
    if !active() {
        return;
    }
    inner(|r| {
        for l in &mut r.listeners {
            l.closed = true;
        }
        for a in &mut r.acceptors {
            a.closed = true;
        }
        r.accept_paused = true;
        r.sync_accepts();
        for slot in 0..r.conns.len() as u32 {
            if r.conns[slot as usize].used {
                r.lose(slot, None);
            }
        }
    });
    let parked = inner(|r| {
        r.acceptors
            .iter_mut()
            .filter_map(|a| std::mem::take(&mut a.parked).then(|| a.event.clone_ref(py)))
            .collect::<Vec<_>>()
    });
    for event in parked {
        event.get().set(py);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let done = inner(|r| r.open == 0 && r.listeners.iter().all(|l| l.inflight == 0));
        if done || Instant::now() >= deadline {
            break;
        }
        if wait(py, Some(Duration::from_millis(20))).is_err() {
            break;
        }
    }
    //: anything still open after the deadline is closed directly
    inner(|r| {
        for c in &r.conns {
            if c.used && !c.fd_closed && !r.cfg.direct {
                // SAFETY: the descriptor belongs to this ring and is closed once here.
                unsafe { libc::close(c.fd) };
            }
        }
    });
    ACTIVE.with(|a| a.set(false));
    let taken = RING.with(|cell| cell.borrow_mut().take());
    drop(taken);
}
