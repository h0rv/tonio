//! A minimal io_uring wrapper on raw syscalls. It needs only `libc`, so it builds from an
//! offline cargo cache, and it uses only features present in Linux 6.8.
//!
//! The ring belongs to one thread. `SINGLE_ISSUER` lets the kernel check this, and
//! `DEFER_TASKRUN` lets it run completion work inside `io_uring_enter` instead of through
//! interrupts and task work.
use std::{
    io,
    os::fd::RawFd,
    ptr,
    sync::atomic::{AtomicU16, AtomicU32, Ordering},
};

pub(super) const OP_POLL_ADD: u8 = 6;
pub(super) const OP_ACCEPT: u8 = 13;
pub(super) const OP_ASYNC_CANCEL: u8 = 14;
pub(super) const OP_CLOSE: u8 = 19;
pub(super) const OP_SEND: u8 = 26;
pub(super) const OP_RECV: u8 = 27;
pub(super) const OP_SHUTDOWN: u8 = 34;

pub(super) const SQE_FIXED_FILE: u8 = 1 << 0;
pub(super) const SQE_IO_LINK: u8 = 1 << 2;
pub(super) const SQE_IO_HARDLINK: u8 = 1 << 3;
pub(super) const SQE_BUFFER_SELECT: u8 = 1 << 5;

pub(super) const CQE_F_BUFFER: u32 = 1;
pub(super) const CQE_F_MORE: u32 = 1 << 1;

const SETUP_CQSIZE: u32 = 1 << 3;
const SETUP_SUBMIT_ALL: u32 = 1 << 7;
const SETUP_COOP_TASKRUN: u32 = 1 << 8;
const SETUP_TASKRUN_FLAG: u32 = 1 << 9;
const SETUP_SINGLE_ISSUER: u32 = 1 << 12;
const SETUP_DEFER_TASKRUN: u32 = 1 << 13;

const FEAT_SINGLE_MMAP: u32 = 1 << 0;
const FEAT_NODROP: u32 = 1 << 1;
const FEAT_EXT_ARG: u32 = 1 << 8;

const ENTER_GETEVENTS: u32 = 1;
const ENTER_EXT_ARG: u32 = 1 << 3;
const SQ_CQ_OVERFLOW: u32 = 1 << 1;
const SQ_TASKRUN: u32 = 1 << 2;
const REGISTER_PBUF_RING: libc::c_uint = 22;
const REGISTER_EVENTFD: libc::c_uint = 4;
const REGISTER_FILES2: libc::c_uint = 13;
const RSRC_REGISTER_SPARSE: u32 = 1;

pub(super) const ACCEPT_MULTISHOT: u16 = 1;
pub(super) const RECV_MULTISHOT: u16 = 1 << 1;
pub(super) const POLL_ADD_MULTI: u32 = 1;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(super) struct Sqe {
    pub opcode: u8,
    pub flags: u8,
    pub ioprio: u16,
    pub fd: i32,
    pub off: u64,
    pub addr: u64,
    pub len: u32,
    pub op_flags: u32,
    pub user_data: u64,
    pub buf_group: u16,
    pub personality: u16,
    pub file_index: i32,
    pub addr3: u64,
    pub pad: u64,
}
const _: () = assert!(size_of::<Sqe>() == 64);

#[repr(C)]
#[derive(Clone, Copy)]
pub(super) struct Cqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}

#[repr(C)]
#[derive(Default)]
struct SqOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    flags: u32,
    dropped: u32,
    array: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
struct CqOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    overflow: u32,
    cqes: u32,
    flags: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
struct Params {
    sq_entries: u32,
    cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    features: u32,
    wq_fd: u32,
    resv: [u32; 3],
    sq_off: SqOffsets,
    cq_off: CqOffsets,
}
const _: () = assert!(size_of::<Params>() == 120);

#[repr(C)]
struct GetEventsArg {
    sigmask: u64,
    sigmask_sz: u32,
    min_wait_usec: u32,
    ts: u64,
}

#[repr(C)]
struct RsrcRegister {
    nr: u32,
    flags: u32,
    resv2: u64,
    data: u64,
    tags: u64,
}
const _: () = assert!(size_of::<RsrcRegister>() == 32);

#[repr(C)]
struct BufReg {
    ring_addr: u64,
    ring_entries: u32,
    bgid: u16,
    flags: u16,
    resv: [u64; 3],
}

pub(super) struct Mapping {
    ptr: *mut u8,
    len: usize,
}

impl Mapping {
    pub(super) fn anon(len: usize) -> io::Result<Self> {
        // SAFETY: anonymous private mapping, no fd, checked below.
        let ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { ptr: ptr.cast(), len })
    }

    fn ring(fd: RawFd, len: usize, offset: i64) -> io::Result<Self> {
        // SAFETY: the kernel defines these offsets for a ring descriptor.
        let ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd,
                offset,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self { ptr: ptr.cast(), len })
    }

    pub(super) fn ptr(&self) -> *mut u8 {
        self.ptr
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: the mapping was created by mmap with this length.
        unsafe { libc::munmap(self.ptr.cast(), self.len) };
    }
}

pub(super) struct Raw {
    pub fd: RawFd,
    _rings: Mapping,
    _sqes_map: Mapping,
    sqes: *mut Sqe,
    sq_head: *const AtomicU32,
    sq_tail: *const AtomicU32,
    sq_flags: *const AtomicU32,
    sq_mask: u32,
    sq_n: u32,
    cq_head: *const AtomicU32,
    cq_tail: *const AtomicU32,
    cq_overflow: *const AtomicU32,
    cq_mask: u32,
    cqes: *const Cqe,
    tail: u32,
    head: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Options {
    pub entries: u32,
    pub cq_entries: u32,
    pub defer_taskrun: bool,
    pub taskrun_flag: bool,
}

impl Raw {
    pub(super) fn open(opts: &Options) -> io::Result<Self> {
        let mut p = Params {
            flags: SETUP_CQSIZE | SETUP_SUBMIT_ALL | SETUP_SINGLE_ISSUER,
            cq_entries: opts.cq_entries,
            ..Default::default()
        };
        p.flags |= if opts.defer_taskrun {
            SETUP_DEFER_TASKRUN
        } else {
            SETUP_COOP_TASKRUN
        };
        if opts.taskrun_flag {
            p.flags |= SETUP_TASKRUN_FLAG;
        }
        // SAFETY: p matches struct io_uring_params.
        let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, opts.entries, &raw mut p) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = fd as RawFd;
        let need = FEAT_SINGLE_MMAP | FEAT_NODROP | FEAT_EXT_ARG;
        if p.features & need != need {
            // SAFETY: fd was just created here.
            unsafe { libc::close(fd) };
            return Err(io::Error::other("io_uring lacks SINGLE_MMAP, NODROP or EXT_ARG"));
        }
        let sq_len = p.sq_off.array as usize + p.sq_entries as usize * 4;
        let cq_len = p.cq_off.cqes as usize + p.cq_entries as usize * size_of::<Cqe>();
        let built = (|| {
            let rings = Mapping::ring(fd, sq_len.max(cq_len), 0)?;
            let sqes_map = Mapping::ring(fd, p.sq_entries as usize * size_of::<Sqe>(), 0x1000_0000)?;
            Ok::<_, io::Error>((rings, sqes_map))
        })();
        let (rings, sqes_map) = match built {
            Ok(m) => m,
            Err(err) => {
                // SAFETY: fd was just created here.
                unsafe { libc::close(fd) };
                return Err(err);
            }
        };
        let base = rings.ptr();
        // SAFETY: offsets come from the kernel and lie inside the mapping.
        unsafe {
            let u32_at = |off: u32| base.add(off as usize).cast::<AtomicU32>();
            let array = base.add(p.sq_off.array as usize).cast::<u32>();
            for i in 0..p.sq_entries {
                array.add(i as usize).write(i);
            }
            Ok(Self {
                fd,
                sqes: sqes_map.ptr().cast(),
                sq_head: u32_at(p.sq_off.head),
                sq_tail: u32_at(p.sq_off.tail),
                sq_flags: u32_at(p.sq_off.flags),
                sq_mask: *u32_at(p.sq_off.ring_mask).cast::<u32>(),
                sq_n: p.sq_entries,
                cq_head: u32_at(p.cq_off.head),
                cq_tail: u32_at(p.cq_off.tail),
                cq_overflow: u32_at(p.cq_off.overflow),
                cq_mask: *u32_at(p.cq_off.ring_mask).cast::<u32>(),
                cqes: base.add(p.cq_off.cqes as usize).cast(),
                tail: 0,
                head: 0,
                _rings: rings,
                _sqes_map: sqes_map,
            })
        }
    }

    /// Register an empty fixed-file table of `slots` entries (direct descriptors). The kernel
    /// refuses a table larger than the soft RLIMIT_NOFILE (io_uring/rsrc.c, io_sqe_files_register).
    pub(super) fn register_files_sparse(&self, slots: u32) -> io::Result<()> {
        let reg = RsrcRegister {
            nr: slots,
            flags: RSRC_REGISTER_SPARSE,
            resv2: 0,
            data: 0,
            tags: 0,
        };
        // SAFETY: reg matches struct io_uring_rsrc_register and lives through the call.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                self.fd,
                REGISTER_FILES2,
                &raw const reg,
                size_of::<RsrcRegister>() as u32,
            )
        };
        if rc < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }

    /// The kernel signals `efd` when completion work is queued for a DEFER_TASKRUN ring, which
    /// is the only way to learn of it without entering the ring.
    pub(super) fn register_eventfd(&self, efd: RawFd) -> io::Result<()> {
        let v: i32 = efd;
        // SAFETY: v is a valid i32 that lives through the call.
        let rc = unsafe { libc::syscall(libc::SYS_io_uring_register, self.fd, REGISTER_EVENTFD, &raw const v, 1u32) };
        if rc < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }

    /// Entries written but not yet consumed by the kernel.
    pub(super) fn pending(&self) -> u32 {
        // SAFETY: sq_head points into the live mapping.
        self.tail.wrapping_sub(unsafe { (*self.sq_head).load(Ordering::Acquire) })
    }

    pub(super) fn room(&self) -> u32 {
        self.sq_n - self.pending()
    }

    /// The caller has checked `room`.
    pub(super) fn push(&mut self, sqe: Sqe) {
        // SAFETY: the slot is inside the SQE array and is unowned by the kernel.
        unsafe { self.sqes.add((self.tail & self.sq_mask) as usize).write(sqe) };
        self.tail = self.tail.wrapping_add(1);
    }

    pub(super) fn cq_ready(&self) -> bool {
        // SAFETY: cq_tail points into the live mapping.
        self.head != unsafe { (*self.cq_tail).load(Ordering::Acquire) }
    }

    pub(super) fn peek(&mut self) -> Option<Cqe> {
        if !self.cq_ready() {
            return None;
        }
        // SAFETY: the slot lies below the tail we just read.
        let cqe = unsafe { *self.cqes.add((self.head & self.cq_mask) as usize) };
        self.head = self.head.wrapping_add(1);
        Some(cqe)
    }

    pub(super) fn release_cq(&self) {
        // SAFETY: cq_head points into the live mapping.
        unsafe { (*self.cq_head).store(self.head, Ordering::Release) };
    }

    pub(super) fn cq_overflowed(&self) -> bool {
        // SAFETY: sq_flags points into the live mapping.
        unsafe { (*self.sq_flags).load(Ordering::Relaxed) & SQ_CQ_OVERFLOW != 0 }
    }

    /// Deferred completion work is queued. Set by the kernel only on a ring made with `taskrun_flag`,
    /// and cleared when an enter with GETEVENTS runs the work.
    pub(super) fn taskrun_pending(&self) -> bool {
        // SAFETY: sq_flags points into the live mapping.
        unsafe { (*self.sq_flags).load(Ordering::Relaxed) & SQ_TASKRUN != 0 }
    }

    pub(super) fn overflow_count(&self) -> u32 {
        // SAFETY: cq_overflow points into the live mapping.
        unsafe { (*self.cq_overflow).load(Ordering::Relaxed) }
    }

    pub(super) fn publish(&self) {
        // SAFETY: sq_tail points into the live mapping.
        unsafe { (*self.sq_tail).store(self.tail, Ordering::Release) };
    }
}

/// Free of `&Raw` so that the caller can run it with the thread state detached.
pub(super) fn enter_raw(fd: RawFd, to_submit: u32, min_complete: u32, timeout_ns: Option<u64>) -> io::Result<()> {
    let mut flags = ENTER_GETEVENTS;
    let ts = [
        (timeout_ns.unwrap_or(0) / 1_000_000_000) as i64,
        (timeout_ns.unwrap_or(0) % 1_000_000_000) as i64,
    ];
    let arg = GetEventsArg {
        sigmask: 0,
        sigmask_sz: 0,
        min_wait_usec: 0,
        ts: ts.as_ptr() as u64,
    };
    let (argp, argsz) = if timeout_ns.is_some() {
        flags |= ENTER_EXT_ARG;
        (&raw const arg as *const libc::c_void, size_of::<GetEventsArg>())
    } else {
        (ptr::null(), 0)
    };
    // SAFETY: arg and ts live through the call; the kernel copies them before waiting.
    let rc = unsafe { libc::syscall(libc::SYS_io_uring_enter, fd, to_submit, min_complete, flags, argp, argsz) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// How many connections wait to be accepted on a listening TCP socket.
pub(super) fn waiting_on(fd: RawFd) -> io::Result<u32> {
    const LISTEN: u8 = 10;
    //: the first 32 bytes of struct tcp_info: eight bytes, then rto, ato, snd_mss, rcv_mss, unacked, sacked
    let mut info = [0u32; 8];
    let mut len = size_of_val(&info) as libc::socklen_t;
    // SAFETY: the kernel writes at most len bytes into info.
    let rc = unsafe { libc::getsockopt(fd, libc::IPPROTO_TCP, libc::TCP_INFO, info.as_mut_ptr().cast(), &raw mut len) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    if info[0].to_ne_bytes()[0] != LISTEN {
        return Err(io::Error::other("not a listening TCP socket"));
    }
    //: a listening socket reports the length of its accept queue as unacked
    Ok(info[6])
}

/// Submit without waiting and without running deferred completion work.
pub(super) fn submit_raw(fd: RawFd, to_submit: u32) -> io::Result<()> {
    // SAFETY: no argument block is passed, and the published entries stay valid until they complete.
    let rc = unsafe {
        libc::syscall(libc::SYS_io_uring_enter, fd, to_submit, 0u32, 0u32, ptr::null::<libc::c_void>(), 0usize)
    };
    if rc < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

impl Drop for Raw {
    fn drop(&mut self) {
        // SAFETY: closing the ring descriptor cancels what remains. The mappings drop after.
        unsafe { libc::close(self.fd) };
    }
}

pub(super) struct BufRing {
    ring: Mapping,
    mem: Mapping,
    count: u32,
    size: u32,
    tail: u16,
}

impl BufRing {
    pub(super) fn new(fd: RawFd, count: u32, size: u32, bgid: u16) -> io::Result<Self> {
        if !count.is_power_of_two() || count > 32768 || size == 0 {
            return Err(io::Error::other("buffer count must be a power of two up to 32768"));
        }
        let ring = Mapping::anon(count as usize * 16)?;
        let mem = Mapping::anon(count as usize * size as usize)?;
        let mut reg = BufReg {
            ring_addr: ring.ptr() as u64,
            ring_entries: count,
            bgid,
            flags: 0,
            resv: [0; 3],
        };
        // SAFETY: reg matches struct io_uring_buf_reg and the ring memory outlives the ring fd.
        let mut rc = unsafe { libc::syscall(libc::SYS_io_uring_register, fd, REGISTER_PBUF_RING, &raw const reg, 1u32) };
        if rc < 0 {
            let first = io::Error::last_os_error();
            // Ubuntu 6.8.0-136 and later reject an all-zero registration and accept a
            // nonzero first reserved word (Launchpad #2162843). Ported from the PyPy and
            // Rust io_uring submissions of the $12 server challenge.
            reg.resv[0] = 1;
            // SAFETY: as above.
            rc = unsafe { libc::syscall(libc::SYS_io_uring_register, fd, REGISTER_PBUF_RING, &raw const reg, 1u32) };
            if rc < 0 {
                return Err(first);
            }
        }
        let mut bufs = Self {
            ring,
            mem,
            count,
            size,
            tail: 0,
        };
        for bid in 0..count {
            bufs.add(bid as u16);
        }
        bufs.publish();
        Ok(bufs)
    }

    pub(super) fn count(&self) -> u32 {
        self.count
    }

    /// Hand a buffer back. The kernel does not see it until `publish`.
    pub(super) fn add(&mut self, bid: u16) {
        let i = (self.tail as u32 & (self.count - 1)) as usize;
        // SAFETY: slot i is inside the ring. The tail shares its bytes with the reserved
        // field of slot zero, so write the three fields, never the whole slot.
        unsafe {
            let slot = self.ring.ptr().add(i * 16);
            slot.cast::<u64>().write(self.mem.ptr() as u64 + bid as u64 * self.size as u64);
            slot.add(8).cast::<u32>().write(self.size);
            slot.add(12).cast::<u16>().write(bid);
        }
        self.tail = self.tail.wrapping_add(1);
    }

    pub(super) fn publish(&self) {
        // SAFETY: offset 14 of slot zero is the producer tail.
        unsafe { (*self.ring.ptr().add(14).cast::<AtomicU16>()).store(self.tail, Ordering::Release) };
    }

    /// The caller must not use the slice after handing the buffer back.
    pub(super) fn get(&self, bid: u16, len: usize) -> *const u8 {
        debug_assert!(len <= self.size as usize);
        // SAFETY: bid < count, as it came from the kernel.
        unsafe { self.mem.ptr().add(bid as usize * self.size as usize) }
    }
}
