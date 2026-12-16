#[cfg(unix)]
use std::os::fd::FromRawFd;
#[cfg(windows)]
use std::os::windows::io::{BorrowedSocket, FromRawSocket};
use std::{
    cell::Cell,
    collections::BinaryHeap,
    io::Read,
    mem::ManuallyDrop,
    sync::{Arc, Condvar, Mutex, atomic},
    thread,
    time::{Duration, Instant},
};

use crossbeam_deque::{Injector, Worker};
use crossbeam_utils::sync::Parker;
#[cfg(unix)]
use mio::unix::SourceFd;
use mio::{Interest, Poll, Token, Waker, event};
use pyo3::prelude::*;

#[cfg(unix)]
use crate::sig::SigMaskGuard;
use crate::{
    blocking::BlockingRunnerPool,
    handles::BoxedHandle,
    io::{
        RawFd, TOKEN_SIGNALS, TOKEN_WAKER,
        schedule::{ScheduledIO, Wakeup, readiness_from_event},
    },
    // py::copy_context,
    time::Timer,
    work::{LOCAL_WORKER, WorkSchedule, WorkerState, work_loop},
};

//: how many released I/O entries the runtime keeps for reuse
const IO_POOL_CAP: usize = 256;

//: handles the current-thread runtime runs between two I/O polls
const CURRENT_THREAD_BUDGET: usize = 64;

pub struct RuntimeState {
    buf: Box<[u8]>,
    io: Poll,
    //: Python's socketpair objects own these descriptors. Closing them here as well would close
    //  whatever descriptor reuses the numbers before Python closes them a second time.
    sig_sock: (ManuallyDrop<socket2::Socket>, ManuallyDrop<socket2::Socket>),
}

#[pyclass(frozen, subclass, module = "tonio._tonio")]
pub struct Runtime {
    #[cfg(unix)]
    io_table: crate::io::table::IoTable,
    #[cfg(windows)]
    io_registrations: papaya::HashMap<usize, Arc<ScheduledIO>>,
    //: released entries that can serve the next registration, saving an allocation and a free
    io_pool: Mutex<Vec<Arc<ScheduledIO>>>,
    io_registry: arc_swap::ArcSwapOption<mio::Registry>,
    io_pending_release: Mutex<Vec<Arc<ScheduledIO>>>,
    io_needs_release: atomic::AtomicBool,
    #[cfg(windows)]
    io_sources: papaya::HashMap<usize, Mutex<mio::IoSource<BorrowedSocket<'static>>>>,
    #[cfg(windows)]
    io_pending_rearm: Mutex<Vec<usize>>,
    #[cfg(windows)]
    io_needs_rearm: atomic::AtomicBool,
    waker: arc_swap::ArcSwapOption<Waker>,
    handles_sched: Mutex<BinaryHeap<Timer>>,
    blocking_pool: BlockingRunnerPool,
    //: `Injector` need to be Boxed as it exceeds the alignment CPython's object allocator gives a pyclass
    pub work_injector: Box<Injector<BoxedHandle>>,
    work_schedule: arc_swap::ArcSwapOption<WorkSchedule>,
    pub work_stopping: atomic::AtomicBool,
    epoch: Instant,
    closed: atomic::AtomicBool,
    sig_set: std::collections::HashSet<u8>,
    sig_wfd: arc_swap::ArcSwap<Py<PyAny>>,
    sig_handlers: papaya::HashMap<u8, Py<crate::events::Event>>,
    sig_listening: atomic::AtomicBool,
    sig_loop_unhandled: atomic::AtomicBool,
    // sig_wfd: RwLock<Py<PyAny>>,
    stopping: atomic::AtomicBool,
    ssock_r: arc_swap::ArcSwap<Py<PyAny>>,
    ssock_w: arc_swap::ArcSwap<Py<PyAny>>,
    threads_cb: usize,
    use_pyctx: bool,
    //: the epoll descriptor of the running poller, or -1
    io_fd: atomic::AtomicI32,
}

impl Runtime {
    #[inline(always)]
    fn poll(
        &self,
        py: Python,
        state: &mut RuntimeState,
        events: &mut event::Events,
        nonblocking: bool,
    ) -> std::result::Result<(), std::io::Error> {
        //: release deregistered entries
        //  NOTE: This is the only place `Arc`s are dropped, and it runs strictly between poll batches:
        //        any token still in flight from the previous batch stayed valid through its dispatch,
        //        the kernel deregistration happened before the entry was parked,
        //        so no future batch can carry its token
        if self.io_needs_release.swap(false, atomic::Ordering::Acquire) {
            let mut released = self.io_pending_release.lock().unwrap();
            let mut pool = self.io_pool.lock().unwrap();
            for mut io in released.drain(..) {
                //: only an entry nobody else holds can be handed to another descriptor
                let unique = Arc::get_mut(&mut io).is_some();
                crate::io::iotrace!(RELEASE, &io, unique);
                if pool.len() < IO_POOL_CAP && unique {
                    pool.push(io);
                }
            }
        }

        //: re-arm interests (AFD polls are one-shot)
        #[cfg(windows)]
        if self.io_needs_rearm.swap(false, atomic::Ordering::Acquire) {
            let pending = std::mem::take(&mut *self.io_pending_rearm.lock().unwrap());
            let regs = self.io_registrations.pin();
            let sources = self.io_sources.pin();
            for token in pending {
                if let (Some(io), Some(source)) = (regs.get(&token), sources.get(&token))
                    && let Some(interest) = io.wanted_interest()
                {
                    _ = state
                        .io
                        .registry()
                        .reregister(&mut *source.lock().unwrap(), Token(token), interest);
                }
            }
        }

        //: get proper poll timeout
        let mut sched_time: Option<u64> = None;
        {
            let guard_sched = self.handles_sched.lock().unwrap();
            if let Some(timer) = guard_sched.peek() {
                let tick = Instant::now().duration_since(self.epoch).as_micros();
                sched_time = Some(if timer.when > tick {
                    (timer.when - tick) as u64
                } else {
                    0
                });
            }
        }

        let timeout = if nonblocking {
            Some(Duration::ZERO)
        } else {
            sched_time.map(Duration::from_micros)
        };
        //: a zero timeout never blocks, thus there is no reason to release the thread state
        #[cfg(target_os = "linux")]
        let poll_result = if crate::uring::active() {
            //: the ring waits for completions, timers and, through a poll on the epoll
            //  descriptor, for wakeups. The epoll descriptor is read only when it fired.
            match crate::uring::wait(py, timeout) {
                Ok(true) => {
                    let result = state.io.poll(events, Some(Duration::ZERO));
                    crate::uring::mio_more(events.iter().count() >= 128);
                    result
                }
                Ok(false) => {
                    events.clear();
                    Ok(())
                }
                Err(err) => Err(err),
            }
        } else if timeout == Some(Duration::ZERO) {
            state.io.poll(events, timeout)
        } else {
            py.detach(|| state.io.poll(events, timeout))
        };
        #[cfg(not(target_os = "linux"))]
        let poll_result = if timeout == Some(Duration::ZERO) {
            state.io.poll(events, timeout)
        } else {
            py.detach(|| state.io.poll(events, timeout))
        };

        //: handle events
        for event in events.iter() {
            match event.token().0 {
                TOKEN_WAKER => {}
                TOKEN_SIGNALS => self.handle_io_signals(py, state),
                token => {
                    //: get the handler from the token and compute our readiness word from the event
                    //  NOTE: the token is the exposed address of the Arc, kept alive at least until the release point
                    //        at the top of the loop cycle. Only the poll cycle can free deregistrations,
                    //        thus safety is guaranteed here.
                    let io = unsafe { &*std::ptr::with_exposed_provenance::<ScheduledIO>(token) };
                    let ready = readiness_from_event(event);
                    #[cfg(feature = "iotrace")]
                    {
                        let live = io.live.load(atomic::Ordering::Acquire);
                        crate::io::iotrace!(SET_READY, io, ready);
                        if !live {
                            crate::io::iotrace!(STALE_EVENT, io, ready);
                        }
                    }
                    io.set_readiness(ready);
                    //: wake and schedule work
                    let (reader, writer) = io.wake(ready);
                    //: the current-thread runtime wakes the waiters right here: the polling thread is the only
                    //  worker, so queueing the event as a handle would only delay the same work by one turn
                    if self.threads_cb == 0 {
                        for wakeup in reader.into_iter().chain(writer) {
                            match wakeup {
                                Wakeup::Event(ev) => _ = ev.get().set(py),
                                Wakeup::Waker(waker) => waker.wake(py),
                            }
                        }
                        continue;
                    }
                    for wakeup in reader.into_iter().chain(writer) {
                        self.add_wakeup(wakeup);
                    }
                }
            }
        }

        //: handle timers
        {
            let mut guard_sched = self.handles_sched.lock().unwrap();
            if let Some(timer) = guard_sched.peek() {
                let tick = Instant::now().duration_since(self.epoch).as_micros();
                if timer.when <= tick {
                    while let Some(timer) = guard_sched.peek() {
                        if timer.when > tick {
                            break;
                        }
                        let handle = guard_sched.pop().unwrap();
                        if handle.target.is_dead() {
                            continue;
                        }
                        self.defer_handle(Box::new(handle));
                    }
                }
            }
        }

        poll_result
    }

    pub(crate) fn io_register(&self, fd: RawFd, interest: Interest) -> anyhow::Result<Arc<ScheduledIO>> {
        let registry = self
            .io_registry
            .load_full()
            .ok_or_else(|| anyhow::anyhow!("runtime is not running"))?;
        let pooled = self.io_pool.lock().unwrap().pop();
        #[cfg(feature = "iotrace")]
        let from_pool = pooled.is_some();
        let io = match pooled {
            Some(mut io) => match Arc::get_mut(&mut io) {
                Some(entry) => {
                    entry.reset(fd);
                    io
                }
                None => Arc::new(ScheduledIO::new(fd)),
            },
            None => Arc::new(ScheduledIO::new(fd)),
        };
        let token = Arc::as_ptr(&io).expose_provenance();
        #[cfg(unix)]
        self.io_table.insert(&io);
        #[cfg(windows)]
        self.io_registrations.pin().insert(token, io.clone());

        #[cfg(unix)]
        let mut source = SourceFd(&fd);

        #[cfg(windows)]
        let mut source = mio::IoSource::new(unsafe { BorrowedSocket::borrow_raw(fd) });

        #[cfg(feature = "iotrace")]
        io.live.store(true, atomic::Ordering::Release);
        if let Err(err) = registry.register(&mut source, Token(token), interest) {
            crate::io::iotrace!(REGISTER_FAIL, &io, 0);
            #[cfg(feature = "iotrace")]
            io.live.store(false, atomic::Ordering::Release);
            #[cfg(unix)]
            self.io_table.remove(&io);
            #[cfg(windows)]
            self.io_registrations.pin().remove(&token);
            return Err(err.into());
        }

        #[cfg(windows)]
        self.io_sources.pin().insert(token, Mutex::new(source));

        crate::io::iotrace!(REGISTER, &io, from_pool);
        Ok(io)
    }

    pub(crate) fn io_deregister(&self, io: &Arc<ScheduledIO>) {
        #[cfg(windows)]
        let token = Arc::as_ptr(io).expose_provenance();
        #[cfg(unix)]
        let removed = self.io_table.remove(io);
        #[cfg(windows)]
        let removed = self.io_registrations.pin().remove(&token).cloned();
        if removed.is_none() {
            crate::io::iotrace!(DEREG_MISS, io, 0);
        }
        if let Some(io) = removed {
            #[cfg(feature = "iotrace")]
            io.live.store(false, atomic::Ordering::Release);
            #[cfg(unix)]
            if let Some(registry) = self.io_registry.load().as_ref() {
                _ = registry.deregister(&mut SourceFd(&io.fd));
            }
            #[cfg(windows)]
            {
                let sources = self.io_sources.pin();
                if let Some(source) = sources.get(&token)
                    && let Some(registry) = self.io_registry.load().as_ref()
                {
                    _ = registry.deregister(&mut *source.lock().unwrap());
                }
                sources.remove(&token);
            }
            //: shutdown any leftofer work
            crate::io::iotrace!(DEREGISTER, &io, 1);
            let (reader, writer) = io.shutdown();
            crate::io::iotrace!(SHUTDOWN_DEREG, &io, u8::from(reader.is_some()) | u8::from(writer.is_some()) << 1);
            for wakeup in reader.into_iter().chain(writer) {
                self.add_wakeup(wakeup);
            }
            //: add to the release queue
            self.io_pending_release.lock().unwrap().push(io.clone());
            self.io_needs_release.store(true, atomic::Ordering::Release);
        }
    }

    #[cfg(windows)]
    pub(crate) fn io_rearm(&self, token: usize) {
        self.io_pending_rearm.lock().unwrap().push(token);
        if !self.io_needs_rearm.swap(true, atomic::Ordering::AcqRel) {
            self.wake();
        }
    }

    fn stop_threads(&self, py: Python, cond: Arc<(Mutex<usize>, Condvar)>) {
        self.work_stopping.store(true, atomic::Ordering::Release);
        if let Some(sched) = self.work_schedule.load_full() {
            for unparker in &sched.unparkers {
                unparker.unpark();
            }
        }
        py.detach(|| {
            let (lock, cvar) = &*cond;
            let _guard = cvar.wait_while(lock.lock().unwrap(), |pending| *pending > 0);
        });
    }

    #[inline(always)]
    fn read_from_sock(&self, socket: &mut socket2::Socket, buf: &mut [u8]) -> usize {
        let mut len = 0;
        loop {
            match socket.read(&mut buf[len..]) {
                Ok(readn) if readn > 0 => len += readn,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                _ => break,
            }
        }
        len
    }

    #[cfg(unix)]
    #[inline(always)]
    fn handle_io_signals(&self, py: Python, state: &mut RuntimeState) {
        let sock = &mut state.sig_sock.0;
        let read = self.read_from_sock(sock, &mut state.buf);
        if read > 0 && self.sig_listening.load(atomic::Ordering::Relaxed) {
            let handlers = self.sig_handlers.pin();
            for sig in &state.buf[..read] {
                if let Some(event) = handlers.get(sig) {
                    self.add_io_handle(Box::new(event.clone_ref(py)));
                } else {
                    self.sig_loop_unhandled.store(true, atomic::Ordering::Relaxed);
                    self.stopping.store(true, atomic::Ordering::Release);
                }
            }
        }
    }

    #[cfg(windows)]
    #[inline(always)]
    fn handle_io_signals(&self, py: Python, state: &mut RuntimeState) {
        let sock = &mut state.sig_sock.0;
        let read = self.read_from_sock(sock, &mut state.buf);
        if let Some(source) = self.io_sources.pin().get(&TOKEN_SIGNALS) {
            _ = state
                .io
                .registry()
                .reregister(&mut *source.lock().unwrap(), Token(TOKEN_SIGNALS), Interest::READABLE);
        }
        if read == 0 || !self.sig_listening.load(atomic::Ordering::Relaxed) {
            return;
        }

        let handlers = self.sig_handlers.pin();
        for sig in &state.buf[..read] {
            if let Some(event) = handlers.get(sig) {
                self.add_io_handle(Box::new(event.clone_ref(py)));
            } else {
                self.sig_loop_unhandled.store(true, atomic::Ordering::Relaxed);
                self.stopping.store(true, atomic::Ordering::Release);
            }
        }
    }

    fn init_sig_socket(
        &self,
        py: Python,
        registry: &mio::Registry,
    ) -> anyhow::Result<(ManuallyDrop<socket2::Socket>, ManuallyDrop<socket2::Socket>)> {
        let fdr: usize = self
            .ssock_r
            .load()
            .call_method0(py, pyo3::intern!(py, "fileno"))?
            .extract(py)?;
        let fdw: usize = self
            .ssock_w
            .load()
            .call_method0(py, pyo3::intern!(py, "fileno"))?
            .extract(py)?;

        #[cfg(unix)]
        let socks = unsafe {
            (
                #[allow(clippy::cast_possible_wrap)]
                ManuallyDrop::new(socket2::Socket::from_raw_fd(fdr as i32)),
                #[allow(clippy::cast_possible_wrap)]
                ManuallyDrop::new(socket2::Socket::from_raw_fd(fdw as i32)),
            )
        };
        #[cfg(windows)]
        let socks = unsafe {
            (
                ManuallyDrop::new(socket2::Socket::from_raw_socket(fdr as RawFd)),
                ManuallyDrop::new(socket2::Socket::from_raw_socket(fdw as RawFd)),
            )
        };

        #[cfg(unix)]
        let fdr: RawFd = fdr.try_into()?;
        #[cfg(unix)]
        let mut source = SourceFd(&fdr);
        #[cfg(windows)]
        let mut source = mio::IoSource::new(unsafe { BorrowedSocket::borrow_raw(fdr as RawFd) });

        registry.register(&mut source, Token(TOKEN_SIGNALS), Interest::READABLE)?;
        #[cfg(windows)]
        self.io_sources.pin().insert(TOKEN_SIGNALS, Mutex::new(source));

        Ok(socks)
    }

    #[cfg(unix)]
    fn drop_sig_socket(&self, py: Python, state: &mut RuntimeState) -> anyhow::Result<()> {
        let fd: usize = self
            .ssock_r
            .load()
            .call_method0(py, pyo3::intern!(py, "fileno"))?
            .extract(py)?;
        #[allow(clippy::cast_possible_wrap)]
        let fd = fd as i32;
        state.io.registry().deregister(&mut SourceFd(&fd))?;

        Ok(())
    }

    fn cleanup_io(&self, state: &mut RuntimeState) {
        #[cfg(unix)]
        {
            self.io_table.for_each(|io| {
                _ = state.io.registry().deregister(&mut SourceFd(&io.fd));
                #[cfg(feature = "iotrace")]
                io.live.store(false, atomic::Ordering::Release);
                let (_reader, _writer) = io.stop();
                crate::io::iotrace!(
                    SHUTDOWN_CLEANUP,
                    io,
                    u8::from(_reader.is_some()) | u8::from(_writer.is_some()) << 1
                );
            });
            self.io_table.clear();
        }
        #[cfg(windows)]
        {
            let regs = self.io_registrations.pin();
            let sources = self.io_sources.pin();
            for (_, source) in &sources {
                _ = state.io.registry().deregister(&mut *source.lock().unwrap());
            }
            sources.clear();
            for (_, io) in &regs {
                _ = io.stop();
            }
            self.io_needs_rearm.store(false, atomic::Ordering::Release);
            self.io_pending_rearm.lock().unwrap().clear();
            regs.clear();
        }
        self.io_needs_release.store(false, atomic::Ordering::Release);
        self.io_pending_release.lock().unwrap().clear();
        self.io_pool.lock().unwrap().clear();
        crate::io::iotrace!(CLEANUP_DONE);
    }

    fn teardown(&self, py: Python, state: &mut RuntimeState, threads_cvar: Arc<(Mutex<usize>, Condvar)>) {
        #[cfg(unix)]
        {
            _ = self.drop_sig_socket(py, state);
        }
        crate::io::iotrace!(TEARDOWN);
        self.cleanup_io(state);
        self.stop_threads(py, threads_cvar);
        crate::io::iotrace!(WORKERS_STOPPED);
        self.work_schedule.swap(None);
        self.waker.swap(None);
        self.io_registry.swap(None);
    }

    #[inline(always)]
    fn wake(&self) {
        _ = self.waker.load().as_ref().map(|v| v.wake());
    }

    pub fn add_handle(&self, handle: BoxedHandle) {
        let local = LOCAL_WORKER.with(Cell::get);
        if local.is_null() {
            self.work_injector.push(handle);
            self.wake_current_thread();
        } else {
            unsafe { (*local).push(handle) };
        }
        self.maybe_unpark_workers();
    }

    //: The current-thread runtime has no worker to unpark. Work pushed by another
    //  thread must interrupt the poll. Work pushed by the runtime thread itself is
    //  picked up before the next blocking poll.
    #[inline(always)]
    fn wake_current_thread(&self) {
        if self.threads_cb == 0 && LOCAL_WORKER.with(Cell::get).is_null() {
            self.wake();
        }
    }

    fn add_wakeup(&self, wakeup: Wakeup) {
        match wakeup {
            Wakeup::Event(ev) => self.add_io_handle(Box::new(ev)),
            Wakeup::Waker(waker) => self.add_io_handle(Box::new(waker)),
        }
    }

    #[inline]
    pub fn add_io_handle(&self, handle: BoxedHandle) {
        self.work_injector.push(handle);
        if self.threads_cb == 0 {
            self.wake_current_thread();
        } else if let Some(sched) = self.work_schedule.load().as_ref() {
            sched.unpark();
        }
    }

    pub fn defer_handle(&self, handle: BoxedHandle) {
        self.work_injector.push(handle);
        self.wake_current_thread();
        self.maybe_unpark_workers();
    }

    //: the current-thread runtime has no workers, so skip the arc_swap load
    #[inline(always)]
    fn maybe_unpark_workers(&self) {
        if self.threads_cb == 0 {
            return;
        }
        if let Some(sched) = self.work_schedule.load().as_ref() {
            sched.unpark_one();
        }
    }

    pub fn add_timer(&self, timer: Timer) {
        if {
            let mut guard = self.handles_sched.lock().unwrap();
            let earlier_head = guard.peek().is_some_and(|head| head.when <= timer.when);
            guard.push(timer);
            !earlier_head
        } {
            //: the current-thread runtime reads the timer heap before every poll
            if self.threads_cb != 0 || LOCAL_WORKER.with(Cell::get).is_null() {
                self.wake();
            }
        }
    }
}

impl Runtime {
    //: One thread polls I/O and runs coroutines. No handoff to a worker, no parking.
    //  Ready I/O and timers enter through the injector and alternate with local work,
    //  so a coroutine that keeps rescheduling itself cannot starve them.
    fn run_current_thread(
        pyself: &Py<Self>,
        py: Python,
        state: &mut RuntimeState,
        events: &mut event::Events,
    ) -> PyResult<()> {
        let rself = pyself.get();
        let worker = Worker::new_fifo();
        let mut work_state = WorkerState {
            read_buf: vec![0; 262_144].into_boxed_slice(),
        };
        LOCAL_WORKER.with(|c| c.set(&raw const worker));
        rself.work_stopping.store(false, atomic::Ordering::Release);

        #[cfg(unix)]
        let _sigmask = SigMaskGuard::block_sigchld();

        let result = loop {
            let mut pending = true;
            for turn in 0..CURRENT_THREAD_BUDGET {
                if rself.stopping.load(atomic::Ordering::Acquire) {
                    break;
                }
                let handle = if turn % 2 == 0 {
                    Self::steal_injected(rself).or_else(|| worker.pop())
                } else {
                    worker.pop().or_else(|| Self::steal_injected(rself))
                };
                let Some(handle) = handle else {
                    pending = false;
                    break;
                };
                handle.run(py, pyself, &mut work_state);
            }
            if rself.stopping.load(atomic::Ordering::Acquire) {
                break Ok(());
            }
            if let Err(err) = rself.poll(py, state, events, pending)
                && err.kind() != std::io::ErrorKind::Interrupted
            {
                rself.sig_loop_unhandled.swap(false, atomic::Ordering::Relaxed);
                break Err(err.into());
            }
        };

        let result = result.and_then(|()| {
            if rself.sig_loop_unhandled.swap(false, atomic::Ordering::Relaxed) {
                py.check_signals()?;
                return Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "Unhandled signal in poll loop",
                ));
            }
            Ok(())
        });

        #[cfg(target_os = "linux")]
        crate::uring::shutdown(py);
        //: drop queued handles while the thread state is still attached
        while worker.pop().is_some() {}
        LOCAL_WORKER.with(|c| c.set(std::ptr::null()));
        rself.teardown(py, state, Arc::new((Mutex::new(0), Condvar::new())));
        result
    }

    /// The epoll descriptor, if the calling thread is this runtime's current-thread loop.
    #[cfg(target_os = "linux")]
    pub(crate) fn current_thread_io_fd(&self) -> Option<std::os::fd::RawFd> {
        let fd = self.io_fd.load(atomic::Ordering::Acquire);
        (self.threads_cb == 0 && fd >= 0 && !LOCAL_WORKER.with(Cell::get).is_null()).then_some(fd)
    }

    #[inline(always)]
    fn steal_injected(&self) -> Option<BoxedHandle> {
        loop {
            match self.work_injector.steal() {
                crossbeam_deque::Steal::Success(handle) => return Some(handle),
                crossbeam_deque::Steal::Retry => {}
                crossbeam_deque::Steal::Empty => return None,
            }
        }
    }
}

#[pymethods]
impl Runtime {
    #[new]
    pub(crate) fn new(
        py: Python,
        threads: usize,
        threads_blocking: usize,
        threads_blocking_timeout: u64,
        context: bool,
        signals: Vec<u8>,
    ) -> Self {
        let mut sig_set = std::collections::HashSet::with_capacity(signals.len());
        for sig in signals {
            sig_set.insert(sig);
        }

        Self {
            #[cfg(unix)]
            io_table: crate::io::table::IoTable::with_capacity(128),
            #[cfg(windows)]
            io_registrations: papaya::HashMap::with_capacity(128),
            io_pool: Mutex::new(Vec::with_capacity(IO_POOL_CAP)),
            io_registry: None.into(),
            io_pending_release: Mutex::new(Vec::new()),
            io_needs_release: atomic::AtomicBool::new(false),
            #[cfg(windows)]
            io_sources: papaya::HashMap::with_capacity(128),
            #[cfg(windows)]
            io_pending_rearm: Mutex::new(Vec::new()),
            #[cfg(windows)]
            io_needs_rearm: atomic::AtomicBool::new(false),
            waker: None.into(),
            handles_sched: Mutex::new(BinaryHeap::with_capacity(32)),
            blocking_pool: BlockingRunnerPool::new(threads_blocking, threads_blocking_timeout),
            work_injector: Box::new(Injector::new()),
            work_schedule: None.into(),
            work_stopping: atomic::AtomicBool::new(false),
            epoch: Instant::now(),
            // ssock: RwLock::new(None),
            closed: atomic::AtomicBool::new(false),
            sig_set,
            sig_wfd: arc_swap::ArcSwap::new(py.None().into()),
            sig_handlers: papaya::HashMap::with_capacity(32),
            sig_listening: atomic::AtomicBool::new(false),
            sig_loop_unhandled: atomic::AtomicBool::new(false),
            // sig_wfd: RwLock::new(py.None()),
            stopping: atomic::AtomicBool::new(false),
            ssock_r: arc_swap::ArcSwap::new(py.None().into()),
            ssock_w: arc_swap::ArcSwap::new(py.None().into()),
            threads_cb: threads,
            use_pyctx: context,
            io_fd: atomic::AtomicI32::new(-1),
        }
    }

    #[getter(_clock)]
    pub(crate) fn _get_clock(&self) -> u128 {
        Instant::now().duration_since(self.epoch).as_micros()
    }

    #[getter(_closed)]
    fn _get_closed(&self) -> bool {
        self.closed.load(atomic::Ordering::Acquire)
    }

    #[setter(_closed)]
    fn _set_closed(&self, val: bool) {
        self.closed.store(val, atomic::Ordering::Release);
    }

    #[getter(_stopping)]
    fn _get_stopping(&self) -> bool {
        self.stopping.load(atomic::Ordering::Acquire)
    }

    #[setter(_stopping)]
    fn _set_stopping(&self, val: bool) {
        self.stopping.store(val, atomic::Ordering::Release);
        self.wake();
    }

    #[getter(_sig_listening)]
    fn _get_sig_listening(&self) -> bool {
        self.sig_listening.load(atomic::Ordering::Relaxed)
    }

    #[setter(_sig_listening)]
    fn _set_sig_listening(&self, val: bool) {
        self.sig_listening.store(val, atomic::Ordering::Relaxed);
    }

    #[getter(_sig_wfd)]
    fn _get_sig_wfd(&self, py: Python) -> Py<PyAny> {
        self.sig_wfd.load().clone_ref(py)
    }

    #[setter(_sig_wfd)]
    fn _set_sig_wfd(&self, val: Py<PyAny>) {
        self.sig_wfd.swap(val.into());
    }

    #[getter(_sigset)]
    fn _get_sigset(&self) -> Vec<&u8> {
        self.sig_set.iter().collect()
    }

    #[getter(_ssock_r)]
    fn _get_ssock_r(&self, py: Python) -> Py<PyAny> {
        self.ssock_r.load().clone_ref(py)
    }

    #[setter(_ssock_r)]
    fn _set_ssock_r(&self, val: Py<PyAny>) {
        self.ssock_r.swap(val.into());
    }

    #[getter(_ssock_w)]
    fn _get_ssock_w(&self, py: Python) -> Py<PyAny> {
        self.ssock_w.load().clone_ref(py)
    }

    #[setter(_ssock_w)]
    fn _set_ssock_w(&self, val: Py<PyAny>) {
        self.ssock_w.swap(val.into());
    }

    fn _spawn_pygen(&self, py: Python, coro: Py<PyAny>) {
        if self.use_pyctx {
            let ctx = unsafe {
                let ret = pyo3::ffi::PyContext_CopyCurrent();
                Bound::from_owned_ptr(py, ret).unbind()
            };
            self.add_handle(Box::new(crate::handles::PyGenCtxHandle::new(py, coro, ctx)));
            return;
        }
        self.add_handle(Box::new(crate::handles::PyGenHandle::new(py, coro)));
    }

    pub(crate) fn _spawn_pyasyncgen(&self, py: Python, coro: Py<PyAny>) {
        if self.use_pyctx {
            let ctx = unsafe {
                let ret = pyo3::ffi::PyContext_CopyCurrent();
                Bound::from_owned_ptr(py, ret).unbind()
            };
            self.add_handle(Box::new(crate::handles::PyAsyncGenCtxHandle::new(py, coro, ctx)));
            return;
        }
        self.add_handle(Box::new(crate::handles::PyAsyncGenHandle::new(py, coro)));
    }

    #[pyo3(signature = (f, *args, **kwargs))]
    fn _spawn_blocking(
        &self,
        py: Python,
        f: Py<PyAny>,
        args: Py<PyAny>,
        kwargs: Option<Py<PyAny>>,
    ) -> PyResult<(
        Py<crate::blocking::BlockingTaskCtl>,
        Py<crate::events::Event>,
        Py<crate::events::ResultHolder>,
    )> {
        let ctx = match self.use_pyctx {
            true => unsafe {
                let ret = pyo3::ffi::PyContext_CopyCurrent();
                let bound = Bound::from_owned_ptr(py, ret).unbind();
                Some(bound)
            },
            false => None,
        };
        let (task, ctl, event, rh) = crate::blocking::BlockingTask::new(py, f, args, kwargs, ctx);
        self.blocking_pool
            .run(task)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        Ok((ctl, event, rh))
    }

    fn _sig_add(&self, py: Python, sig: u8) -> PyResult<Py<crate::events::Event>> {
        let event = Py::new(py, crate::events::Event::new())?;
        self.sig_handlers.pin().insert(sig, event.clone_ref(py));
        Ok(event)
    }

    fn _sig_rem(&self, sig: u8) -> bool {
        self.sig_handlers.pin().remove(&sig).is_some()
    }

    fn _run(pyself: Py<Self>, py: Python) -> PyResult<()> {
        let rself = pyself.get();
        let poll = Poll::new()?;
        let waker = Waker::new(poll.registry(), Token(TOKEN_WAKER))?;
        let sig_sock = rself.init_sig_socket(py, poll.registry())?;
        let registry = poll.registry().try_clone()?;
        let mut events = event::Events::with_capacity(128);
        let mut state = RuntimeState {
            buf: vec![0; 4096].into_boxed_slice(),
            io: poll,
            sig_sock,
        };

        crate::io::iotrace!(RUN_START);
        rself.io_registry.swap(Some(Arc::new(registry)));
        rself.waker.swap(Some(Arc::new(waker)));
        #[cfg(target_os = "linux")]
        rself
            .io_fd
            .store(std::os::fd::AsRawFd::as_raw_fd(&state.io), atomic::Ordering::Release);

        if rself.threads_cb == 0 {
            return Self::run_current_thread(&pyself, py, &mut state, &mut events);
        }

        let n = rself.threads_cb;
        let mut workers = Vec::with_capacity(n);
        let mut parkers = Vec::with_capacity(n);
        let mut stealers = Vec::with_capacity(n);
        let mut unparkers = Vec::with_capacity(n);
        let mut idle_flags = Vec::with_capacity(n);
        for _ in 0..n {
            let worker = Worker::new_lifo();
            stealers.push(worker.stealer());
            workers.push(worker);
            let parker = Parker::new();
            unparkers.push(parker.unparker().clone());
            parkers.push(parker);
            idle_flags.push(atomic::AtomicBool::new(false));
        }
        let schedule = Arc::new(WorkSchedule::new(stealers, unparkers, idle_flags));
        rself.work_stopping.store(false, atomic::Ordering::Release);
        rself.work_schedule.swap(Some(schedule.clone()));

        let threads_cb_cvar = Arc::new((Mutex::new(n), Condvar::new()));
        for (idx, (worker, parker)) in workers.into_iter().zip(parkers).enumerate() {
            let runtime = pyself.clone_ref(py);
            let schedule = schedule.clone();
            let cvar = threads_cb_cvar.clone();
            thread::spawn(move || work_loop(schedule, runtime, idx, worker, parker, cvar));
        }

        #[cfg(unix)]
        let _sigmask = SigMaskGuard::block_sigchld();

        loop {
            if rself.stopping.load(atomic::Ordering::Acquire) {
                break;
            }
            if let Err(err) = rself.poll(py, &mut state, &mut events, false) {
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                rself.sig_loop_unhandled.swap(false, atomic::Ordering::Relaxed);
                rself.teardown(py, &mut state, threads_cb_cvar);
                return Err(err.into());
            }
        }

        #[allow(clippy::obfuscated_if_else)]
        let res = rself
            .sig_loop_unhandled
            .swap(false, atomic::Ordering::Relaxed)
            .then(|| match py.check_signals() {
                err @ Err(_) => err,
                _ => Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "Unhandled signal in poll loop",
                )),
            })
            .unwrap_or(Ok(()));

        rself.teardown(py, &mut state, threads_cb_cvar);
        res
    }
}

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    module.add_class::<Runtime>()?;

    Ok(())
}
