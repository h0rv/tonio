//! A completion-based io_uring transport for the current-thread runtime.
//!
//! The runtime thread owns one ring. A loop turn runs ready coroutines, then makes one
//! `io_uring_enter` that submits every queued entry and waits for completions. Sends, closes
//! and re-arms are queued while Python runs and leave together in that call. The same call
//! also waits for timers (through its timeout argument) and for wakeups from other threads
//! and signals (through a multishot poll on the runtime's epoll descriptor), so the thread
//! blocks nowhere else.
//!
//! The Python side is a callback protocol in the style of asyncio's `Protocol`, because
//! completion events map to callbacks without a coroutine per connection.
//!
//! Design notes, with the sources they come from. The $12 server challenge is MIT licensed
//! (Copyright (c) 2026 arjaythedev and the challenge contributors).
//! * Multishot receive with a provided buffer ring, the ENOBUFS re-arm list bounded to half
//!   the buffers per turn, and the user data layout of op, generation and slot come from the
//!   PyPy submission (python-pypy-iouring-kiwamizamurai, PR 284).
//! * Ring flags (`SINGLE_ISSUER`, `DEFER_TASKRUN`, `SUBMIT_ALL`, large `CQSIZE`), the shutdown
//!   followed by close, the Ubuntu 6.8 buffer ring registration workaround and the rule that a
//!   burst may not re-arm every receive at once come from the Rust submission
//!   (rust-iouring-kensac, PR 264). The kernel keeps a socket alive while a request holds it,
//!   so a close has to end the receive first.
//! * Both stop accepting well before the descriptor table fills. This file does the same
//!   with a hard cap and a resume gap, and keeps spare slots for accepts already in flight.
//!
//! Every submitted entry posts exactly one completion, apart from multishot entries, which
//! post several and one last without the MORE flag. A connection slot is reused only when
//! all of its entries have completed, so a late completion can never reach a new owner.
#![allow(clippy::too_many_arguments)]

mod raw;
mod send_queue;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    io,
    os::fd::RawFd,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};

use pyo3::{
    exceptions::{PyOSError, PyRuntimeError, PyValueError},
    ffi,
    prelude::*,
    types::{PyBytes, PyDict, PyList, PyTuple},
};
use raw::{
    ACCEPT_MULTISHOT, BufRing, CQE_F_BUFFER, CQE_F_MORE, Cqe, OP_ACCEPT, OP_ASYNC_CANCEL, OP_CLOSE, OP_POLL_ADD, OP_RECV,
    OP_SEND, OP_SHUTDOWN, Options, POLL_ADD_MULTI, RECV_MULTISHOT, Raw, SQE_BUFFER_SELECT, SQE_FIXED_FILE, SQE_IO_HARDLINK,
    SQE_IO_LINK, Sqe,
};

const T_ACCEPT: u64 = 1;
const T_RECV: u64 = 2;
const T_SEND: u64 = 3;
const T_SHUTDOWN: u64 = 4;
const T_CLOSE: u64 = 5;
const T_CANCEL: u64 = 6;
const T_MIO: u64 = 7;
const T_RWAKE: u64 = 8;
const BGID: u16 = 1;
const MAX_RINGS: u32 = 16;
const RETRY_ACCEPT_AFTER: Duration = Duration::from_millis(50);
const RETRY_RING_AFTER: Duration = Duration::from_secs(1);
const SLOT_CHUNK: u32 = 1024;
//: most connections one pass takes from one listener when it accepts only those that wait
const COUNT_MAX: u32 = 128;
//: most receives renewed in one pass
const RENEW_BATCH: usize = 32;

#[inline]
fn tag(op: u64, gn: u32, slot: u32) -> u64 {
    op << 56 | (gn as u64 & 0xFF_FFFF) << 32 | slot as u64
}

/// Ask the processor to load `len` bytes into its cache. Does nothing on other processors than x86-64.
#[inline]
#[allow(unused_variables)]
fn load_early(p: *const u8, len: usize) {
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        for at in (0..len).step_by(64) {
            // SAFETY: a prefetch reads nothing the program can see and never faults.
            unsafe { _mm_prefetch::<_MM_HINT_T0>(p.wrapping_add(at).cast::<i8>()) };
        }
    }
}

#[derive(Clone)]
struct Config {
    multishot: bool,
    max_connections: u32,
    accept_depth: u32,
    resume_gap: u32,
    high_water: usize,
    low_water: usize,
    cqe_budget: usize,
    wait_min: u32,
    //: with wait_min above one, the longest a wait holds completions back for a fuller pass
    wait_max: Option<Duration>,
    //: connections that stay idle this long are closed. `None` costs nothing.
    idle_timeout: Option<Duration>,
    //: accepted sockets are direct descriptors in each ring's fixed-file table, not process
    //  descriptors. `Conn::fd` then holds the index in the table of `Conn::ring`.
    direct: bool,
    //: connection records, in use or not, that the transport may hold
    slots: u32,
    //: rings are added while connections need them, up to this many
    max_rings: u32,
    //: rings after the first are entered once per pass, only when they have entries to submit or
    //  deferred work (the kernel flags it), and never make the pass skip its wait
    lazy_rings: bool,
    //: On Linux 6.8 (but not 7.0) an entry on a direct descriptor keeps every descriptor closed after it was
    //  submitted in memory, about 4 KB each, until the entry completes. A receive can last as long as its
    //  connection, so after this many closes the receives armed before them are cancelled and armed again.
    //  Zero never renews.
    renew_after: u32,
    //: received requests wait in a list, and each pass answers this many, newest first. Zero answers all, in order.
    newest_first: usize,
    //: with `newest_first`, the oldest request gets every fourth answer once it has waited this long
    overdue: Duration,
    //: accept only connections that already wait, because an accept that finds none costs the kernel a
    //  socket and a file that it frees again. Nothing announces them, so this needs a wait with a time limit.
    count_waiting: bool,
    ring: RingOptions,
}

/// What it takes to open one more ring like the first.
#[derive(Clone, Copy)]
struct RingOptions {
    raw: Options,
    buffers: u32,
    buffer_size: u32,
    //: entries of the fixed-file table, zero without direct descriptors
    table: u32,
    //: rings after the first have an eventfd that ends the wait on the first one
    wakes: bool,
}

#[derive(Default, Clone)]
struct Stats {
    enters: u64,
    blocking_enters: u64,
    other_enters: u64,
    skipped_enters: u64,
    http_direct: u64,
    http_adopted: u64,
    sqes: u64,
    cqes: u64,
    cq_accept: u64,
    cq_recv: u64,
    cq_send: u64,
    cq_other: u64,
    accepted: u64,
    rejected: u64,
    closed: u64,
    enobufs: u64,
    send_short: u64,
    overflow_turns: u64,
    backlog_pushes: u64,
    accept_pauses: u64,
    accept_errors: u64,
    peak_open: u64,
    mio_wakes: u64,
    callback_errors: u64,
    idle_closed: u64,
    renewed: u64,
    streams_accepted: u64,
}

/// What an accepted connection becomes: a callback protocol, a stream that goes to the acceptor
/// with the given index, or a connection that the driver answers with that entry of
/// `Inner::https`.
enum Kind {
    Proto(Py<PyAny>),
    Stream(usize),
    Http(u8),
}

/// Accepted streams that no coroutine has taken yet, and the event that wakes the one
/// coroutine waiting for the next.
struct Acceptor {
    queue: VecDeque<Py<UringStream>>,
    event: Py<Event>,
    parked: bool,
    closed: bool,
}

struct Listener {
    fd: RawFd,
    _sock: Py<PyAny>,
    kind: Kind,
    wanted: bool,
    closed: bool,
    inflight: u32,
    //: accept entries in flight on each ring (direct mode only ever uses more than ring 0)
    per_ring: Vec<u32>,
    cancel_sent: bool,
    //: with `count_waiting`, connections to accept now. Zero outside `accept_waiting`.
    waiting: u32,
}

/// Who gets the bytes of a connection that is not a stream.
#[derive(Default, Clone, Copy, PartialEq)]
enum DataTo {
    /// The protocol object, through `data_fn`.
    #[default]
    Protocol,
    /// The driver answers HTTP requests itself.
    Http,
    /// As `Http`, and the reply to one request is pending.
    HttpBusy,
}

#[derive(Default)]
struct Conn {
    used: bool,
    fd: RawFd,
    //: the ring that owns this connection's descriptor
    ring: u8,
    gn: u32,
    //: kernel entries that have not completed yet
    inflight: u16,
    recv_armed: bool,
    //: the value of `Inner::epoch` when the receive was armed
    epoch: u32,
    //: a completed receive waits in `Inner::ready`, and later ones of this connection wait here, in order
    queued: bool,
    later: Vec<(Cqe, Option<Py<PyBytes>>)>,
    cancel_sent: bool,
    paused: bool,
    eof: bool,
    closing: bool,
    dead: bool,
    lost_queued: bool,
    lost_done: bool,
    chain_sent: bool,
    shutdown_sent: bool,
    fd_closed: bool,
    sending: bool,
    paused_writes: bool,
    off: usize,
    qbytes: usize,
    q: send_queue::SendQueue<Py<PyBytes>>,
    proto: Option<Py<PyAny>>,
    data_fn: Option<Py<PyAny>>,
    data_to: DataTo,
    //: the entry of `Inner::https` that answers this connection
    http: u8,
    transport: Option<Py<Transport>>,
    //: stream mode: a coroutine reads and writes, nothing is called back
    stream: bool,
    //: a coroutine is parked in recv
    rd_waiting: bool,
    //: a coroutine is parked in send_all, above the high water mark
    wr_waiting: bool,
    //: most bytes the next receive may take
    want: u32,
    //: received but not yet handed to a coroutine
    ready: Option<Py<PyBytes>>,
    //: sticky socket error, raised by every later recv and send_all
    rerr: Option<i32>,
    revent: Option<Py<Event>>,
    wevent: Option<Py<Event>>,
    flags: Option<Arc<StreamFlags>>,
    //: set while the peer is silent and nothing is queued (only with an idle timeout)
    idle_since: Option<Instant>,
}

/// The parts of a stream's state that its handle must still answer after the slot is reused.
#[derive(Default)]
struct StreamFlags {
    disconnected: AtomicBool,
    timed_out: AtomicBool,
}

enum Note {
    Lost(Option<i32>),
    PauseWriting,
    ResumeWriting,
    WakeRead,
    WakeWrite,
}

//: at most three linked entries are ever submitted together
struct Group {
    n: u8,
    e: [Sqe; 3],
}

/// One io_uring instance. Ring 0 carries the runtime wakeup. In direct mode more rings exist
/// because a fixed-file table cannot hold more entries than the soft RLIMIT_NOFILE (checked in
/// io_sqe_files_register), so each ring holds that many connections at most.
struct RingState {
    // Field order matters: the ring closes before the buffers it points into unmap.
    raw: Raw,
    bufs: BufRing,
    backlog: VecDeque<Group>,
    //: rings after the first: the eventfd the kernel signals when deferred work is queued
    efd: RawFd,
    wake: bool,
    wake_armed: bool,
    //: slots in the fixed-file table, and how many hold a socket or a close not yet finished
    table: u32,
    used: u32,
    //: accept entries in flight on this ring
    accepts: u32,
}

impl RingState {
    /// Open ring number `k`. Rings after the first get an eventfd, which ring 0 polls.
    fn open(o: &RingOptions, direct: bool, k: usize) -> io::Result<Self> {
        let raw = Raw::open(&o.raw)?;
        let bufs = BufRing::new(raw.fd, o.buffers, o.buffer_size, BGID)?;
        let mut ring = Self {
            raw,
            bufs,
            backlog: VecDeque::new(),
            efd: -1,
            wake: false,
            wake_armed: false,
            table: o.table,
            used: 0,
            accepts: 0,
        };
        if direct {
            ring.raw
                .register_files_sparse(o.table)
                .map_err(|e| io::Error::new(e.kind(), format!("registering a fixed-file table of {} entries: {e}", o.table)))?;
            if k > 0 && o.wakes {
                // SAFETY: plain eventfd creation, checked below. The ring owns it from here and closes it on drop.
                ring.efd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
                if ring.efd < 0 {
                    return Err(io::Error::last_os_error());
                }
                ring.raw.register_eventfd(ring.efd)?;
            }
        }
        Ok(ring)
    }

    /// Accepts this ring can still take. With `margin`, an eighth of the table (1,024 at most) stays free.
    fn room(&self, margin: bool) -> u32 {
        let keep = if margin { (self.table / 8).min(1024) } else { 0 };
        self.table.saturating_sub(self.used + self.accepts + keep)
    }
}

impl Drop for RingState {
    fn drop(&mut self) {
        if self.efd >= 0 {
            // SAFETY: the eventfd was created by this ring state and is closed once.
            unsafe { libc::close(self.efd) };
        }
    }
}

struct Inner {
    rings: Vec<RingState>,
    cfg: Config,
    mio_fd: RawFd,
    mio_armed: bool,
    mio_pending: bool,
    conns: Vec<Conn>,
    free: Vec<u32>,
    open: u32,
    listeners: Vec<Listener>,
    accept_paused: bool,
    accept_retry_at: Option<Instant>,
    accept_probing: bool,
    ring_retry_at: Option<Instant>,
    starved: Vec<(u32, u32)>,
    ready: VecDeque<(Cqe, usize, Instant, Option<Py<PyBytes>>)>,
    notes: Vec<(u32, u32, Note)>,
    graveyard: Vec<Py<PyAny>>,
    acceptors: Vec<Acceptor>,
    //: the time at the end of the last wait, kept only with an idle timeout
    now: Instant,
    sweep_at: Option<Instant>,
    //: direct descriptors closed since the last renewal of receives began
    released: u32,
    //: connection records that the renewal under way may look at now
    renew_due: usize,
    //: counts the renewals
    epoch: u32,
    //: the next connection record that the renewal under way looks at
    renew_at: Option<usize>,
    https: Vec<Rc<native::Http>>,
    stats: Stats,
}

thread_local! {
    static RING: RefCell<Option<Box<Inner>>> = const { RefCell::new(None) };
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
}

#[inline]
pub(crate) fn active() -> bool {
    ACTIVE.with(Cell::get)
}

fn not_here() -> PyErr {
    PyRuntimeError::new_err("the io_uring transport is only usable on the thread that created it")
}

/// Like `with`, but a missing or busy ring is `None` instead of an error. A stream operation
/// that finds no ring reports its connection as closed.
fn try_with<R>(f: impl FnOnce(&mut Inner) -> R) -> Option<R> {
    RING.with(|cell| cell.try_borrow_mut().ok().and_then(|mut guard| guard.as_mut().map(|inner| f(inner))))
}

fn with<R>(f: impl FnOnce(&mut Inner) -> R) -> PyResult<R> {
    RING.with(|cell| {
        let mut guard = cell
            .try_borrow_mut()
            .map_err(|_| PyRuntimeError::new_err("re-entrant io_uring transport call"))?;
        match guard.as_mut() {
            Some(inner) => Ok(f(inner)),
            None => Err(not_here()),
        }
    })
}

// ---------------------------------------------------------------------------------------
// State transitions. Nothing in this impl calls Python.
// ---------------------------------------------------------------------------------------

impl Inner {
    fn sqe(&mut self, e: Sqe) {
        self.push_group(0, &[e]);
    }

    fn push_group(&mut self, ring: usize, entries: &[Sqe]) {
        self.stats.sqes += entries.len() as u64;
        let r = &mut self.rings[ring];
        if r.backlog.is_empty() && r.raw.room() as usize >= entries.len() {
            for e in entries {
                r.raw.push(*e);
            }
        } else {
            //: a linked chain must not be split, and order must hold, so wait in software
            self.stats.backlog_pushes += 1;
            let mut g = Group {
                n: entries.len() as u8,
                e: [Sqe::default(); 3],
            };
            g.e[..entries.len()].copy_from_slice(entries);
            r.backlog.push_back(g);
        }
    }

    fn refill_from_backlog(&mut self, ring: usize) {
        let r = &mut self.rings[ring];
        while let Some(g) = r.backlog.front() {
            if (r.raw.room() as usize) < g.n as usize {
                break;
            }
            let g = r.backlog.pop_front().unwrap();
            for e in &g.e[..g.n as usize] {
                r.raw.push(*e);
            }
        }
    }

    /// The flag that makes an entry address a direct descriptor instead of a process one.
    fn fixed(&self) -> u8 {
        if self.cfg.direct { SQE_FIXED_FILE } else { 0 }
    }

    /// Close entry for a connection's descriptor. A direct descriptor is closed by index and
    /// the entry itself must not carry the fixed-file flag (io_close_prep refuses it).
    fn close_sqe(&self, fd: RawFd, gn: u32, slot: u32) -> Sqe {
        let user_data = tag(T_CLOSE, gn, slot);
        if self.cfg.direct {
            Sqe {
                opcode: OP_CLOSE,
                fd: 0,
                file_index: fd + 1,
                user_data,
                ..Default::default()
            }
        } else {
            Sqe {
                opcode: OP_CLOSE,
                fd,
                user_data,
                ..Default::default()
            }
        }
    }

    fn conn_live(&self, slot: u32, gn: u32) -> bool {
        self.conns
            .get(slot as usize)
            .is_some_and(|c| c.used && c.gn & 0xFF_FFFF == gn & 0xFF_FFFF)
    }

    /// The connection record of a receive or send completion.
    fn conn_of(&self, cqe: &Cqe) -> Option<&Conn> {
        matches!(cqe.user_data >> 56, T_RECV | T_SEND)
            .then(|| self.conns.get(cqe.user_data as u32 as usize))
            .flatten()
    }

    /// Before completion `i` of a batch is handled, load what the ones after it will touch.
    fn prefetch(&self, batch: &[Cqe], i: usize) {
        if let Some(c) = batch.get(i + 8).and_then(|cqe| self.conn_of(cqe)) {
            load_early(std::ptr::from_ref(c).cast::<u8>(), size_of::<Conn>());
        }
        if let Some(c) = batch.get(i + 4).and_then(|cqe| self.conn_of(cqe)) {
            if let Some(f) = &c.data_fn {
                load_early(f.as_ptr().cast::<u8>(), 64);
            }
            if let Some(b) = c.q.front() {
                load_early(b.as_ptr().cast::<u8>(), 64);
            }
        }
    }

    /// How the driver answers a live connection, and whether a reply is pending. `None` with a protocol.
    fn http_of(&self, slot: u32) -> Option<(Rc<native::Http>, bool)> {
        let c = &self.conns[slot as usize];
        let busy = match c.data_to {
            DataTo::Http => false,
            DataTo::HttpBusy => true,
            _ => return None,
        };
        (!c.dead).then(|| (self.https[c.http as usize].clone(), busy))
    }

    fn arm_mio(&mut self) {
        self.mio_armed = true;
        self.sqe(Sqe {
            opcode: OP_POLL_ADD,
            fd: self.mio_fd,
            op_flags: libc::POLLIN as u32,
            len: POLL_ADD_MULTI,
            user_data: tag(T_MIO, 0, 0),
            ..Default::default()
        });
    }

    fn arm_recv(&mut self, slot: u32) {
        let multishot = self.cfg.multishot;
        let fixed = self.fixed();
        let c = &mut self.conns[slot as usize];
        if !c.used || c.recv_armed || c.paused || c.closing || c.dead || c.eof {
            return;
        }
        //: a stream receives only while a coroutine waits, one single-shot entry at a time
        if c.stream && !c.rd_waiting {
            return;
        }
        c.recv_armed = true;
        c.epoch = self.epoch;
        c.inflight += 1;
        let ring = c.ring as usize;
        let e = Sqe {
            opcode: OP_RECV,
            flags: SQE_BUFFER_SELECT | fixed,
            ioprio: if multishot && !c.stream { RECV_MULTISHOT } else { 0 },
            fd: c.fd,
            len: if c.stream { c.want } else { 0 },
            user_data: tag(T_RECV, c.gn, slot),
            buf_group: BGID,
            ..Default::default()
        };
        self.push_group(ring, &[e]);
    }

    /// Queue the next piece of the send queue. A closing connection whose last piece goes
    /// out is chained to its shutdown and close, which saves a loop turn.
    fn pump_send(&mut self, slot: u32) {
        let fixed = self.fixed();
        let c = &mut self.conns[slot as usize];
        if !c.used || c.sending || c.dead {
            return;
        }
        let Some(front) = c.q.front() else { return };
        let bytes = front.as_ptr();
        // SAFETY: the Python bytes object is kept alive by the queue until its completion.
        let (ptr, len) = unsafe { (ffi::PyBytes_AsString(bytes) as u64, ffi::PyBytes_Size(bytes) as usize) };
        let (addr, n) = (ptr + c.off as u64, len - c.off);
        let link = c.closing && c.q.len() == 1 && !c.chain_sent;
        c.sending = true;
        c.inflight += 1;
        let (fd, gn, ring) = (c.fd, c.gn, c.ring as usize);
        let mut send = Sqe {
            opcode: OP_SEND,
            flags: fixed,
            fd,
            addr,
            len: n as u32,
            op_flags: (libc::MSG_NOSIGNAL | libc::MSG_WAITALL) as u32,
            user_data: tag(T_SEND, gn, slot),
            ..Default::default()
        };
        if !link {
            self.push_group(ring, &[send]);
            return;
        }
        send.flags = fixed | SQE_IO_LINK;
        let c = &mut self.conns[slot as usize];
        c.chain_sent = true;
        let shut = c.recv_armed;
        c.inflight += 1 + u16::from(shut);
        let close = self.close_sqe(fd, gn, slot);
        if shut {
            let shutdown = Sqe {
                opcode: OP_SHUTDOWN,
                flags: fixed | SQE_IO_HARDLINK,
                fd,
                len: libc::SHUT_RDWR as u32,
                user_data: tag(T_SHUTDOWN, gn, slot),
                ..Default::default()
            };
            self.push_group(ring, &[send, shutdown, close]);
        } else {
            self.push_group(ring, &[send, close]);
        }
    }

    /// Submit the shutdown and close of a connection with nothing left to send.
    fn start_close_chain(&mut self, slot: u32) {
        let c = &mut self.conns[slot as usize];
        if !c.used || c.chain_sent {
            return;
        }
        c.chain_sent = true;
        let (fd, gn, ring) = (c.fd, c.gn, c.ring as usize);
        let shut = c.recv_armed || c.sending;
        c.inflight += 1 + u16::from(shut);
        let close = self.close_sqe(fd, gn, slot);
        if shut {
            let shutdown = Sqe {
                opcode: OP_SHUTDOWN,
                flags: self.fixed() | SQE_IO_HARDLINK,
                fd,
                len: libc::SHUT_RDWR as u32,
                user_data: tag(T_SHUTDOWN, gn, slot),
                ..Default::default()
            };
            self.push_group(ring, &[shutdown, close]);
        } else {
            self.push_group(ring, &[close]);
        }
    }

    /// Mark the connection finished and queue the `connection_lost` callback.
    fn lose(&mut self, slot: u32, errno: Option<i32>) {
        let c = &mut self.conns[slot as usize];
        if !c.used || c.dead {
            return;
        }
        c.dead = true;
        c.closing = true;
        // The piece in flight must stay alive until its completion.
        let keep = usize::from(c.sending);
        while c.q.len() > keep {
            if let Some(b) = c.q.pop_back() {
                self.graveyard.push(b.into_any());
            }
        }
        c.qbytes = 0;
        let gn = c.gn;
        if c.stream {
            if c.rerr.is_none() {
                c.rerr = errno;
            }
            self.notes.push((slot, gn, Note::WakeRead));
            self.notes.push((slot, gn, Note::WakeWrite));
        }
        let c = &mut self.conns[slot as usize];
        if !c.lost_queued {
            c.lost_queued = true;
            self.notes.push((slot, gn, Note::Lost(errno)));
        }
        let c = &mut self.conns[slot as usize];
        if c.chain_sent && c.sending && !c.shutdown_sent {
            //: a graceful close chained behind a send that may never finish: cut the send
            c.shutdown_sent = true;
            c.inflight += 1;
            let (fd, gn, ring) = (c.fd, c.gn, c.ring as usize);
            let flags = self.fixed();
            self.push_group(
                ring,
                &[Sqe {
                    opcode: OP_SHUTDOWN,
                    flags,
                    fd,
                    len: libc::SHUT_RDWR as u32,
                    user_data: tag(T_SHUTDOWN, gn, slot),
                    ..Default::default()
                }],
            );
        }
        self.start_close_chain(slot);
    }

    /// Graceful close: stop reading, flush the queue, then close.
    fn close_after_flush(&mut self, slot: u32) {
        let c = &mut self.conns[slot as usize];
        if !c.used || c.closing {
            return;
        }
        c.closing = true;
        if c.stream && (c.rd_waiting || c.wr_waiting) {
            //: a parked reader or writer must fail with EBADF now, not when the flush ends
            let gn = c.gn;
            self.notes.push((slot, gn, Note::WakeRead));
            self.notes.push((slot, gn, Note::WakeWrite));
        }
        let c = &mut self.conns[slot as usize];
        if c.q.is_empty() && !c.sending {
            self.finish_graceful(slot);
        } else if !c.sending {
            self.pump_send(slot);
        }
    }

    fn finish_graceful(&mut self, slot: u32) {
        let c = &mut self.conns[slot as usize];
        if !c.lost_queued {
            c.lost_queued = true;
            let gn = c.gn;
            self.notes.push((slot, gn, Note::Lost(None)));
        }
        self.start_close_chain(slot);
    }

    /// Free the slot once every entry is back and the descriptor is closed.
    fn maybe_free(&mut self, slot: u32) {
        let c = &mut self.conns[slot as usize];
        if !c.used || c.inflight != 0 || !c.fd_closed || !c.lost_done {
            return;
        }
        if let Some(p) = c.proto.take() {
            self.graveyard.push(p);
        }
        if let Some(f) = c.data_fn.take() {
            self.graveyard.push(f);
        }
        if let Some(t) = c.transport.take() {
            self.graveyard.push(t.into_any());
        }
        while let Some(b) = c.q.pop_front() {
            self.graveyard.push(b.into_any());
        }
        for o in [c.ready.take().map(Py::into_any), c.revent.take().map(Py::into_any), c.wevent.take().map(Py::into_any)]
            .into_iter()
            .flatten()
        {
            self.graveyard.push(o);
        }
        let gn = c.gn.wrapping_add(1) & 0xFF_FFFF;
        *c = Conn {
            gn,
            ..Conn::default()
        };
        self.free.push(slot);
        self.open -= 1;
        self.stats.closed += 1;
        let resume_at = self.cfg.max_connections.saturating_sub(self.cfg.resume_gap);
        if self.accept_paused && self.open <= resume_at {
            self.accept_paused = false;
        }
        self.sync_accepts();
    }

    fn release_slot(&mut self, ring: usize) {
        let r = &mut self.rings[ring];
        r.used = r.used.saturating_sub(1);
        self.released = self.released.saturating_add(1);
        if self.renew_at.is_some() {
            //: The renewal keeps step with the closes, because a burst of it would delay requests. It ends when
            //  about half of the next `renew_after` closes have happened.
            self.renew_due += 1 + 2 * self.conns.len() / self.cfg.renew_after as usize;
        }
        self.sync_accepts();
    }

    /// Cancel a batch of the receives that were armed before many descriptors closed. The cancelled receive
    /// completes with ECANCELED and is armed again there. Bytes that arrive in between stay in the socket.
    fn renew_receives(&mut self) {
        let from = match self.renew_at {
            Some(at) => at,
            None if self.cfg.renew_after > 0 && self.released >= self.cfg.renew_after => {
                self.released = 0;
                self.renew_due = 0;
                self.epoch = self.epoch.wrapping_add(1);
                0
            }
            None => return,
        };
        let end = self.conns.len().min(from + self.renew_due);
        let mut at = from;
        let mut left = RENEW_BATCH;
        while at < end && left > 0 {
            let c = &self.conns[at];
            if c.used && c.recv_armed && !c.cancel_sent && !c.closing && !c.dead && c.epoch != self.epoch {
                self.cancel_recv(at as u32);
                self.stats.renewed += 1;
                left -= 1;
            }
            at += 1;
        }
        self.renew_due -= at - from;
        self.renew_at = (at < self.conns.len()).then_some(at);
    }

    /// Cancel the armed receive, on the ring that holds it.
    fn cancel_recv(&mut self, slot: u32) {
        let c = &mut self.conns[slot as usize];
        c.cancel_sent = true;
        c.inflight += 1;
        let (gn, ring) = (c.gn, c.ring as usize);
        self.push_group(
            ring,
            &[Sqe {
                opcode: OP_ASYNC_CANCEL,
                fd: -1,
                addr: tag(T_RECV, gn, slot),
                user_data: tag(T_CANCEL, gn, slot),
                ..Default::default()
            }],
        );
    }

    /// Ask ring 0 to tell us when ring `k` has deferred work, through the ring's eventfd.
    fn arm_wake(&mut self, k: usize) {
        self.rings[k].wake_armed = true;
        let efd = self.rings[k].efd;
        self.sqe(Sqe {
            opcode: OP_POLL_ADD,
            fd: efd,
            op_flags: libc::POLLIN as u32,
            len: POLL_ADD_MULTI,
            user_data: tag(T_RWAKE, 0, k as u32),
            ..Default::default()
        });
    }

    fn accept_allowed(&self) -> bool {
        !self.accept_paused && self.accept_retry_at.is_none()
    }

    /// Arm one accept for every connection that waits now. Whether accepts were queued.
    fn accept_waiting(&mut self) -> bool {
        if !self.accept_allowed() {
            return false;
        }
        let depth = self.cfg.accept_depth;
        let mut any = false;
        //: a connection without a record can only be reset, so all listeners together take no more than fit
        let mut left = self.free_records();
        for l in &mut self.listeners {
            if l.wanted && !l.closed {
                //: without a count, accepts stay armed as usual
                l.waiting = raw::waiting_on(l.fd).unwrap_or(depth).min(COUNT_MAX).min(l.inflight + left);
                left -= l.waiting.saturating_sub(l.inflight);
                any |= l.waiting > l.inflight;
            }
        }
        if any {
            self.sync_accepts();
        }
        for l in &mut self.listeners {
            l.waiting = 0;
        }
        any
    }

    /// Connection records that no connection and no accept in flight needs.
    fn free_records(&self) -> u32 {
        let armed: u32 = self.listeners.iter().map(|l| l.inflight).sum();
        self.cfg.slots.saturating_sub(self.open + armed)
    }

    fn sync_accepts(&mut self) {
        let allowed = self.accept_allowed();
        let depth = self.cfg.accept_depth;
        let direct = self.cfg.direct;
        for i in 0..self.listeners.len() {
            let l = &self.listeners[i];
            let want = l.wanted && !l.closed && allowed;
            if want {
                //: a multishot accept keeps taking connections off the backlog without
                //  limit, so the cap can be overshot by the whole backlog. A bounded number
                //  of single-shot accepts bounds the overshoot by that number.
                //: after a failed accept (out of descriptors or memory) one accept probes until one succeeds,
                //  so a retry costs one failure and not a whole depth of them
                let target = match (self.cfg.count_waiting, self.accept_probing) {
                    (true, true) => l.waiting.min(1),
                    (true, false) => l.waiting,
                    (false, true) => 1,
                    (false, false) => depth.max(1),
                };
                let fd = l.fd;
                if !direct {
                    while self.listeners[i].inflight < target {
                        self.listeners[i].inflight += 1;
                        self.listeners[i].per_ring[0] += 1;
                        self.sqe(Sqe {
                            opcode: OP_ACCEPT,
                            ioprio: if depth == 0 { ACCEPT_MULTISHOT } else { 0 },
                            fd,
                            op_flags: libc::SOCK_CLOEXEC as u32,
                            user_data: tag(T_ACCEPT, 0, i as u32),
                            ..Default::default()
                        });
                    }
                    continue;
                }
                //: an accept that finds the table full has already taken the connection off the
                //  listen queue, and the kernel can only reset it. So an accept is armed on a
                //  ring only while the ring has more free slots than accepts in flight. The
                //  first pass also keeps a margin free on each ring, so accepting moves to the
                //  next ring before a table is nearly full. The second pass uses the margins
                //  once every ring has reached its own.
                for margin in [true, false] {
                    let mut k = 0;
                    loop {
                        if k == self.rings.len() {
                            //: every ring is at its margin: open the next ring before the margins are used
                            if !(margin && self.listeners[i].inflight < target && self.add_ring()) {
                                break;
                            }
                        }
                        while self.listeners[i].inflight < target && self.rings[k].room(margin) > 0 {
                            self.listeners[i].inflight += 1;
                            self.listeners[i].per_ring[k] += 1;
                            self.rings[k].accepts += 1;
                            self.push_group(
                                k,
                                &[Sqe {
                                    opcode: OP_ACCEPT,
                                    fd,
                                    file_index: -1,
                                    user_data: tag(T_ACCEPT, 0, i as u32),
                                    ..Default::default()
                                }],
                            );
                        }
                        k += 1;
                    }
                }
            } else if self.listeners[i].inflight > 0 && !self.listeners[i].cancel_sent {
                self.listeners[i].cancel_sent = true;
                for k in 0..self.rings.len() {
                    if self.listeners[i].per_ring[k] == 0 {
                        continue;
                    }
                    self.push_group(
                        k,
                        &[Sqe {
                            opcode: OP_ASYNC_CANCEL,
                            fd: -1,
                            addr: tag(T_ACCEPT, 0, i as u32),
                            //: IORING_ASYNC_CANCEL_ALL
                            op_flags: 1,
                            user_data: tag(T_CANCEL, 0, u32::MAX),
                            ..Default::default()
                        }],
                    );
                }
            }
        }
    }

    /// Close every connection whose peer has been silent for the idle timeout, then schedule
    /// the next sweep. A sweep walks the whole table, so it runs a few times per timeout.
    fn sweep_idle(&mut self) {
        let Some(timeout) = self.cfg.idle_timeout else { return };
        if self.sweep_at.is_some_and(|at| self.now < at) {
            return;
        }
        self.sweep_at = Some(self.now + (timeout / 4).clamp(Duration::from_millis(5), Duration::from_secs(5)));
        let now = self.now;
        for slot in 0..self.conns.len() as u32 {
            let c = &mut self.conns[slot as usize];
            let expired = c.used
                && !c.dead
                && !c.closing
                && !c.sending
                && c.q.is_empty()
                && c.idle_since.is_some_and(|t| now.saturating_duration_since(t) >= timeout);
            if expired {
                c.idle_since = None;
                if let Some(f) = &c.flags {
                    f.timed_out.store(true, Ordering::Release);
                }
                self.stats.idle_closed += 1;
                self.lose(slot, None);
            }
        }
    }

    /// Keep a completed receive for later. False when its connection is gone and it can be handled now.
    fn keep(&mut self, py: Python<'_>, cqe: Cqe, ring: usize) -> bool {
        let slot = cqe.user_data as u32;
        if !self.conn_live(slot, (cqe.user_data >> 32) as u32 & 0xFF_FFFF) {
            return false;
        }
        //: a cancelled receive is armed again at once, so that it takes no request's place in the list
        if cqe.res == -libc::ECANCELED && !self.conns[slot as usize].queued {
            return false;
        }
        //: a copy, so that the buffer can receive the next request while this one waits
        let mut data = None;
        if cqe.res > 0 && cqe.flags & CQE_F_BUFFER != 0 {
            let bid = (cqe.flags >> 16) as u16;
            let len = cqe.res as usize;
            // SAFETY: the kernel filled len bytes and the buffer is not handed back yet.
            let bytes = unsafe { std::slice::from_raw_parts(self.rings[ring].bufs.get(bid, len), len) };
            data = Some(PyBytes::new(py, bytes).unbind());
            self.rings[ring].bufs.add(bid);
        }
        let c = &mut self.conns[slot as usize];
        if c.queued {
            c.later.push((cqe, data));
        } else {
            c.queued = true;
            self.ready.push_back((cqe, ring, Instant::now(), data));
        }
        true
    }

    /// The next receive to answer, with the later ones of the same connection. The oldest one gets a share, so none waits forever.
    #[allow(clippy::type_complexity)]
    fn take_ready(&mut self, n: usize) -> Option<(Cqe, usize, Option<Py<PyBytes>>, Vec<(Cqe, Option<Py<PyBytes>>)>)> {
        let front = n % 4 == 3 && self.ready.front()?.2.elapsed() >= self.cfg.overdue;
        let (cqe, ring, _, data) = if front { self.ready.pop_front()? } else { self.ready.pop_back()? };
        let slot = cqe.user_data as u32;
        if !self.conn_live(slot, (cqe.user_data >> 32) as u32 & 0xFF_FFFF) {
            //: the slot may belong to a new connection with receives of its own in the list
            return Some((cqe, ring, data, Vec::new()));
        }
        let c = &mut self.conns[slot as usize];
        c.queued = false;
        Some((cqe, ring, data, std::mem::take(&mut c.later)))
    }

    fn next_slot(&mut self) -> Option<u32> {
        if self.free.is_empty() {
            //: records are made as connections arrive, so a high limit costs nothing until it is used
            let have = self.conns.len() as u32;
            let more = (self.cfg.slots - have).min(SLOT_CHUNK);
            self.conns.resize_with((have + more) as usize, Conn::default);
            self.free.extend((have..have + more).rev());
        }
        self.free.pop()
    }

    /// Open one more ring when every ring has reached its margin. A failure is retried after a second.
    fn add_ring(&mut self) -> bool {
        let k = self.rings.len();
        if !self.cfg.direct || k as u32 >= self.cfg.max_rings || self.ring_retry_at.is_some_and(|t| Instant::now() < t) {
            return false;
        }
        let began = Instant::now();
        match RingState::open(&self.cfg.ring, true, k) {
            Ok(ring) => {
                self.rings.push(ring);
                for l in &mut self.listeners {
                    l.per_ring.push(0);
                }
                self.ring_retry_at = None;
                eprintln!("tonio: opened ring {k} in {} ms", began.elapsed().as_millis());
                true
            }
            Err(err) => {
                self.ring_retry_at = Some(Instant::now() + RETRY_RING_AFTER);
                eprintln!("tonio: opening ring {k} failed: {err}");
                false
            }
        }
    }

    fn timeout(&self) -> Option<Duration> {
        self.accept_retry_at
            .map(|t| t.saturating_duration_since(Instant::now()))
    }
}


mod api;
mod driver;
mod native;
mod stream;
use crate::events::Event;
use api::Transport;
use stream::UringStream;
pub(crate) use api::init_pymodule;
pub(crate) use driver::{mio_more, shutdown, wait};
