//! Linux multishot readiness. Only the main poller touches the ring. Mio still
//! handles the signal socket, the worker waker and notification from the ring.
use std::{
    collections::{HashMap, VecDeque},
    io,
    os::{fd::AsRawFd, unix::net::UnixStream},
    sync::{Arc, Mutex},
};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use mio::{Interest, Token, unix::SourceFd};

use super::schedule::{ScheduledIO, readiness_from_poll};

pub(crate) const TOKEN_RING: usize = 2;
const BATCH: usize = 256;

struct Registration {
    io: Arc<ScheduledIO>,
    mask: u32,
    submitted: bool,
}

#[derive(Default)]
struct State {
    sequence: u64,
    by_fd: HashMap<i32, u64>,
    active: HashMap<u64, Registration>,
    pending: VecDeque<Command>,
}

enum Command {
    Add(u64),
    Remove(u64),
}

#[derive(Default)]
pub(crate) struct Registry(Mutex<State>);

impl Registry {
    // The caller wakes the poller on an empty -> nonempty transition.
    pub(crate) fn register(&self, io: Arc<ScheduledIO>, interest: Interest) -> io::Result<bool> {
        let mut state = self.0.lock().unwrap();
        if state.by_fd.contains_key(&io.fd) {
            return Err(io::Error::from_raw_os_error(libc::EEXIST));
        }
        // Validate before returning to Python, not on the poller's next turn.
        // SAFETY: F_GETFD takes no pointer arguments and doesn't take ownership.
        if unsafe { libc::fcntl(io.fd, libc::F_GETFD) } < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut mask = 0;
        if interest.is_readable() {
            mask |= libc::POLLIN | libc::POLLRDHUP;
        }
        if interest.is_writable() {
            mask |= libc::POLLOUT;
        }
        // User data is never an address. A late completion after close or fd
        // reuse can only refer to a retired ID, not a new registration.
        let id = state
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("ring IDs exhausted"))?;
        state.sequence = id;
        state.by_fd.insert(io.fd, id);
        state.active.insert(
            id,
            Registration {
                io,
                mask: mask as u32,
                submitted: false,
            },
        );
        let wake = state.pending.is_empty();
        state.pending.push_back(Command::Add(id));
        Ok(wake)
    }

    pub(crate) fn deregister(&self, fd: i32) -> bool {
        let mut state = self.0.lock().unwrap();
        let Some(id) = state.by_fd.remove(&fd) else {
            return false;
        };
        if state.active.remove(&id).is_some_and(|r| r.submitted) {
            let wake = state.pending.is_empty();
            state.pending.push_back(Command::Remove(id));
            return wake;
        }
        false
    }
}

pub(crate) struct Driver {
    ring: IoUring,
    pub(crate) registry: Arc<Registry>,
    pub(crate) ready: Vec<(Arc<ScheduledIO>, usize)>,
}

fn poll(fd: i32, mask: u32, id: u64) -> squeue::Entry {
    opcode::PollAdd::new(types::Fd(fd), mask)
        .multi(true)
        .build()
        .user_data(id)
}

fn push(ring: &mut IoUring, entry: squeue::Entry) -> io::Result<()> {
    // SAFETY: only PollAdd and PollRemove are submitted. Neither borrows any
    // userspace buffers. The fd remains registered through submission.
    unsafe { ring.submission().push(&entry) }.map_err(io::Error::other)
}

impl Driver {
    pub(crate) fn new(mio: &mio::Registry) -> io::Result<Self> {
        // Some older kernels implement POLL_ADD but not its multishot flag.
        // Test a ready stream on a disposable ring before starting workers.
        {
            let (sock, _peer) = UnixStream::pair()?;
            let mut probe = IoUring::new(2)?;
            if !probe.params().is_feature_nodrop() {
                return Err(io::Error::other("io_uring needs IORING_FEAT_NODROP"));
            }
            push(&mut probe, poll(sock.as_raw_fd(), libc::POLLOUT as u32, 1))?;
            probe.submit_and_wait(1)?;
            if !probe
                .completion()
                .next()
                .is_some_and(|c| c.result() > 0 && cqueue::more(c.flags()))
            {
                return Err(io::Error::other("io_uring multishot poll unavailable"));
            }
        }
        let ring = IoUring::builder().setup_cqsize(4096).build(BATCH as u32)?;
        mio.register(&mut SourceFd(&ring.as_raw_fd()), Token(TOKEN_RING), Interest::READABLE)?;
        Ok(Self {
            ring,
            registry: Arc::default(),
            ready: Vec::with_capacity(BATCH),
        })
    }

    /// Return true if another nonblocking turn is needed. Limit both directions
    /// so timers and signals still run under continuous socket load.
    pub(crate) fn turn(&mut self) -> io::Result<bool> {
        let mut state = self.registry.0.lock().unwrap();
        for c in self.ring.completion().take(BATCH) {
            let id = c.user_data();
            let result = c.result();
            if id == 0 {
                // A terminal completion can beat POLL_REMOVE.
                if result < 0 && result != -libc::ENOENT && result != -libc::EALREADY {
                    return Err(io::Error::from_raw_os_error(-result));
                }
                continue;
            }
            let Some(reg) = state.active.get_mut(&id) else { continue };
            if result < 0 {
                return Err(io::Error::from_raw_os_error(-result));
            }
            self.ready.push((reg.io.clone(), readiness_from_poll(result)));
            if !cqueue::more(c.flags()) {
                reg.submitted = false;
                state.pending.push_back(Command::Add(id));
            }
        }
        for _ in 0..BATCH {
            let Some(command) = state.pending.pop_front() else {
                break;
            };
            let entry = match command {
                Command::Add(id) => {
                    let Some(reg) = state.active.get_mut(&id) else { continue };
                    reg.submitted = true;
                    poll(reg.io.fd, reg.mask, id)
                }
                Command::Remove(id) => opcode::PollRemove::new(id).build().user_data(0),
            };
            push(&mut self.ring, entry)?;
        }
        // Hold the registry lock until the kernel has consumed every fd. A
        // concurrent close must not let a queued SQE see a recycled descriptor.
        while !self.ring.submission().is_empty() || self.ring.submission().cq_overflow() {
            match self.ring.submit() {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
                Ok(0) if !self.ring.submission().is_empty() => return Err(io::Error::other("io_uring short submit")),
                Ok(_) if self.ring.submission().is_empty() => break,
                Ok(_) => (),
            }
        }
        Ok(!state.pending.is_empty() || !self.ring.completion().is_empty() || self.ring.submission().cq_overflow())
    }
}
