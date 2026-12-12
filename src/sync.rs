use pyo3::prelude::*;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, atomic},
};

use crate::events::Event;

#[pyclass(frozen, subclass, module = "tonio._tonio")]
struct Lock {
    state: atomic::AtomicBool,
    waiters: Mutex<VecDeque<Py<Event>>>,
}

#[pymethods]
impl Lock {
    #[new]
    fn new() -> Self {
        Self {
            state: false.into(),
            waiters: Mutex::new(VecDeque::new()),
        }
    }

    fn acquire(&self, py: Python) -> Option<Py<Event>> {
        if self
            .state
            .compare_exchange(false, true, atomic::Ordering::Acquire, atomic::Ordering::Relaxed)
            .is_err()
        {
            let mut events = self.waiters.lock().unwrap();
            if self
                .state
                .compare_exchange(false, true, atomic::Ordering::Acquire, atomic::Ordering::Relaxed)
                .is_ok()
            {
                return None;
            }
            let event = Py::new(py, Event::new()).unwrap();
            events.push_back(event.clone_ref(py));
            return Some(event);
        }
        None
    }

    fn try_acquire(&self) -> PyResult<()> {
        if self
            .state
            .compare_exchange(false, true, atomic::Ordering::Acquire, atomic::Ordering::Relaxed)
            .is_err()
        {
            return Err(crate::errors::WouldBlock::new_err("Cannot acquire lock"));
        }
        Ok(())
    }

    fn release(&self, py: Python) {
        let mut events = self.waiters.lock().unwrap();
        while let Some(event) = events.pop_front() {
            if event.get().set(py) {
                return;
            }
        }
        self.state.store(false, atomic::Ordering::Release);
    }
}

#[pyclass(frozen, subclass, module = "tonio._tonio")]
struct Semaphore {
    state: Mutex<(usize, VecDeque<Py<Event>>)>,
}

#[pymethods]
impl Semaphore {
    #[new]
    fn new(value: usize) -> Self {
        Self {
            state: Mutex::new((value, VecDeque::new())),
        }
    }

    fn acquire(&self, py: Python) -> Option<Py<Event>> {
        let mut state = self.state.lock().unwrap();
        #[allow(clippy::cast_possible_wrap)]
        let value = state.0 as i32 - state.1.len() as i32;
        if value <= 0 {
            let event = Py::new(py, Event::new()).unwrap();
            state.1.push_back(event.clone_ref(py));
            return Some(event);
        }
        state.0 -= 1;
        None
    }

    fn try_acquire(&self) -> PyResult<()> {
        let mut state = self.state.lock().unwrap();
        #[allow(clippy::cast_possible_wrap)]
        let value = state.0 as i32 - state.1.len() as i32;
        if value <= 0 {
            return Err(crate::errors::WouldBlock::new_err("Cannot acquire semaphore"));
        }
        state.0 -= 1;
        Ok(())
    }

    fn release(&self, py: Python) {
        let mut state = self.state.lock().unwrap();
        while let Some(event) = state.1.pop_front() {
            if event.get().set(py) {
                return;
            }
        }
        state.0 += 1;
    }

    fn tokens(&self) -> usize {
        let state = self.state.lock().unwrap();
        state.0
    }
}

#[pyclass(frozen, subclass, module = "tonio._tonio")]
struct Barrier {
    value: usize,
    count: atomic::AtomicUsize,
    #[pyo3(get)]
    _event: Py<Event>,
}

#[pymethods]
impl Barrier {
    #[new]
    fn new(py: Python, value: usize) -> Self {
        Self {
            value,
            count: 0.into(),
            _event: Py::new(py, Event::new()).unwrap(),
        }
    }

    fn ack(&self, py: Python) -> usize {
        let count = self.count.fetch_add(1, atomic::Ordering::AcqRel);
        if (count + 1) >= self.value {
            self._event.get().set(py);
        }
        count
    }

    fn value(&self) -> usize {
        self.count.load(atomic::Ordering::Relaxed)
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
struct LockCtx {
    lock: Py<Lock>,
    consumed: atomic::AtomicBool,
}

#[pymethods]
impl LockCtx {
    #[new]
    fn new(lock: Py<Lock>) -> Self {
        Self {
            lock,
            consumed: false.into(),
        }
    }

    fn __enter__(&self) -> PyResult<()> {
        if self
            .consumed
            .compare_exchange(false, true, atomic::Ordering::Relaxed, atomic::Ordering::Relaxed)
            .is_err()
        {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Cannot acquire the same lock ctx multiple times.",
            ));
        }
        Ok(())
    }

    fn __exit__(&self, py: Python, _exc_type: Bound<PyAny>, _exc_value: Bound<PyAny>, _exc_tb: Bound<PyAny>) {
        let lock = self.lock.get();
        lock.release(py);
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
struct SemaphoreCtx {
    semaphore: Py<Semaphore>,
    consumed: atomic::AtomicBool,
}

#[pymethods]
impl SemaphoreCtx {
    #[new]
    fn new(semaphore: Py<Semaphore>) -> Self {
        Self {
            semaphore,
            consumed: false.into(),
        }
    }

    fn __enter__(&self) -> PyResult<()> {
        if self
            .consumed
            .compare_exchange(false, true, atomic::Ordering::Relaxed, atomic::Ordering::Relaxed)
            .is_err()
        {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "Cannot acquire the same semaphore ctx multiple times.",
            ));
        }
        Ok(())
    }

    fn __exit__(&self, py: Python, _exc_type: Bound<PyAny>, _exc_value: Bound<PyAny>, _exc_tb: Bound<PyAny>) {
        let semaphore = self.semaphore.get();
        semaphore.release(py);
    }
}

enum SendMode {
    Nowait,
    Retry,
    // Generator send() yields only once, so it needs an acknowledgement on dequeue.
    Legacy,
}

enum SendError {
    Closed,
    Full,
}

impl From<SendError> for PyErr {
    fn from(error: SendError) -> Self {
        match error {
            SendError::Closed => pyo3::exceptions::PyBrokenPipeError::new_err("channel closed"),
            SendError::Full => crate::errors::WouldBlock::new_err("channel full"),
        }
    }
}

type ReceiveResult = (Option<Py<Event>>, bool, Option<Py<PyAny>>);

enum ChannelPullResult {
    Message(Py<PyAny>),
    Empty(Option<Py<Event>>),
    Closed,
}

#[derive(Default)]
struct ChannelState {
    queue: VecDeque<(Py<PyAny>, Option<Py<Event>>)>,
    closed: bool,
    readable: Option<Py<Event>>,
    writable: Option<Py<Event>>,
}

// Share one notification per blocked direction. A wakeup never reserves a message or slot.
fn subscribe(py: Python, slot: &mut Option<Py<Event>>) -> Py<Event> {
    slot.get_or_insert_with(|| Py::new(py, Event::new()).unwrap())
        .clone_ref(py)
}

fn notify(py: Python, event: Option<Py<Event>>) {
    if let Some(event) = event {
        event.get().set(py);
    }
}

struct Channel {
    size: usize,
    state: Mutex<ChannelState>,
    tx: atomic::AtomicUsize,
    rx: atomic::AtomicUsize,
}

impl Channel {
    fn new(size: usize) -> Self {
        Self {
            size,
            state: Mutex::default(),
            tx: 0.into(),
            rx: 0.into(),
        }
    }

    #[inline(always)]
    fn tx_add(&self) {
        self.tx.fetch_add(1, atomic::Ordering::Relaxed);
    }

    #[inline(always)]
    fn rx_add(&self) {
        self.rx.fetch_add(1, atomic::Ordering::Relaxed);
    }

    #[inline(always)]
    fn tx_rem(&self, py: Python) {
        if self.tx.fetch_sub(1, atomic::Ordering::AcqRel) == 1 {
            self.close(py);
        }
    }

    #[inline(always)]
    fn rx_rem(&self, py: Python) {
        if self.rx.fetch_sub(1, atomic::Ordering::AcqRel) == 1 {
            self.close(py);
        }
    }

    fn close(&self, py: Python) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        let readable = state.readable.take();
        let writable = state.writable.take();
        drop(state);
        notify(py, readable);
        notify(py, writable);
    }

    fn readable(&self, py: Python) -> Option<Py<Event>> {
        let mut state = self.state.lock().unwrap();
        (!state.closed && state.queue.is_empty()).then(|| subscribe(py, &mut state.readable))
    }

    fn writable(&self, py: Python) -> Option<Py<Event>> {
        let mut state = self.state.lock().unwrap();
        (!state.closed && state.queue.len() >= self.size).then(|| subscribe(py, &mut state.writable))
    }

    #[inline]
    fn push(&self, py: Python, message: Py<PyAny>, mode: SendMode) -> Result<Option<Py<Event>>, SendError> {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(SendError::Closed);
        }
        let mut ack = None;
        if state.queue.len() >= self.size {
            match mode {
                SendMode::Nowait => return Err(SendError::Full),
                SendMode::Retry => return Ok(Some(subscribe(py, &mut state.writable))),
                SendMode::Legacy => ack = Some(Py::new(py, Event::new()).unwrap()),
            }
        }
        state
            .queue
            .push_back((message, ack.as_ref().map(|event| event.clone_ref(py))));
        let readable = state.readable.take();
        drop(state);
        notify(py, readable);
        Ok(ack)
    }

    #[inline]
    fn pull(&self, py: Python, wait: bool) -> ChannelPullResult {
        let mut state = self.state.lock().unwrap();
        if let Some((message, ack)) = state.queue.pop_front() {
            let writable = if state.queue.len() < self.size {
                state.writable.take()
            } else {
                None
            };
            drop(state);
            notify(py, writable);
            notify(py, ack);
            return ChannelPullResult::Message(message);
        }
        if state.closed {
            return ChannelPullResult::Closed;
        }
        ChannelPullResult::Empty(wait.then(|| subscribe(py, &mut state.readable)))
    }

    fn receive(&self, py: Python) -> PyResult<ReceiveResult> {
        match self.pull(py, true) {
            ChannelPullResult::Message(message) => Ok((None, false, Some(message))),
            ChannelPullResult::Empty(event) => Ok((event, true, None)),
            ChannelPullResult::Closed => Err(pyo3::exceptions::PyBrokenPipeError::new_err("channel closed")),
        }
    }

    fn receive_nowait(&self, py: Python) -> Py<PyAny> {
        match self.pull(py, false) {
            ChannelPullResult::Message(message) => message,
            ChannelPullResult::Closed => py.get_type::<ChannelClosed>().into_any().unbind(),
            ChannelPullResult::Empty(_) => py.get_type::<ChannelEmpty>().into_any().unbind(),
        }
    }

    fn try_receive(&self, py: Python) -> PyResult<Py<PyAny>> {
        match self.pull(py, false) {
            ChannelPullResult::Message(message) => Ok(message),
            ChannelPullResult::Closed => Err(pyo3::exceptions::PyBrokenPipeError::new_err("channel closed")),
            ChannelPullResult::Empty(_) => Err(crate::errors::WouldBlock::new_err("channel empty")),
        }
    }
}

#[pyclass(frozen, module = "tonio._tonio", name = "Channel")]
struct PyChannel {
    inner: Arc<Channel>,
}

#[pymethods]
impl PyChannel {
    #[new]
    fn new(size: usize) -> Self {
        Self {
            inner: Arc::new(Channel::new(size)),
        }
    }
}

#[pyclass(frozen, module = "tonio._tonio", name = "UnboundedChannel")]
struct PyUnboundedChannel {
    inner: Arc<Channel>,
}

#[pymethods]
impl PyUnboundedChannel {
    #[new]
    fn new() -> Self {
        Self {
            inner: Arc::new(Channel::new(usize::MAX)),
        }
    }
}

#[pyclass(frozen, subclass, generic, module = "tonio._tonio")]
struct ChannelSender {
    channel: Arc<Channel>,
}

#[pymethods]
impl ChannelSender {
    #[new]
    fn new(channel: Py<PyChannel>) -> Self {
        let inner = &channel.get().inner;
        inner.tx_add();
        Self { channel: inner.clone() }
    }

    #[classattr]
    #[pyo3(name = "Closed")]
    fn _res_closed(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelClosed>()
    }

    #[classattr]
    #[pyo3(name = "Full")]
    fn _res_full(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelFull>()
    }

    // TODO: clone

    fn close(&self, py: Python) {
        self.channel.close(py);
    }

    fn writable(&self, py: Python) -> Option<Py<Event>> {
        self.channel.writable(py)
    }

    fn _send(&self, py: Python, message: Py<PyAny>) -> PyResult<Option<Py<Event>>> {
        Ok(self.channel.push(py, message, SendMode::Legacy)?)
    }

    fn _send_or_wait(&self, py: Python, message: Py<PyAny>) -> PyResult<Option<Py<Event>>> {
        Ok(self.channel.push(py, message, SendMode::Retry)?)
    }

    fn send_nowait<'p>(&self, py: Python<'p>, message: Py<PyAny>) -> Option<Bound<'p, pyo3::types::PyType>> {
        match self.channel.push(py, message, SendMode::Nowait) {
            Ok(_) => None,
            Err(SendError::Closed) => Some(py.get_type::<ChannelClosed>()),
            Err(SendError::Full) => Some(py.get_type::<ChannelFull>()),
        }
    }

    fn try_send(&self, py: Python, message: Py<PyAny>) -> PyResult<()> {
        self.channel.push(py, message, SendMode::Nowait)?;
        Ok(())
    }
}

impl Drop for ChannelSender {
    fn drop(&mut self) {
        Python::attach(|py| self.channel.tx_rem(py));
    }
}

#[pyclass(frozen, subclass, generic, module = "tonio._tonio")]
struct ChannelReceiver {
    channel: Arc<Channel>,
}

#[pymethods]
impl ChannelReceiver {
    #[new]
    fn new(channel: Py<PyChannel>) -> Self {
        let inner = &channel.get().inner;
        inner.rx_add();
        Self { channel: inner.clone() }
    }

    #[classattr]
    #[pyo3(name = "Closed")]
    fn _res_closed(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelClosed>()
    }

    #[classattr]
    #[pyo3(name = "Empty")]
    fn _res_empty(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelEmpty>()
    }

    // TODO: clone

    fn readable(&self, py: Python) -> Option<Py<Event>> {
        self.channel.readable(py)
    }

    fn _receive(&self, py: Python) -> PyResult<ReceiveResult> {
        self.channel.receive(py)
    }

    fn receive_nowait(&self, py: Python) -> Py<PyAny> {
        self.channel.receive_nowait(py)
    }

    fn try_receive(&self, py: Python) -> PyResult<Py<PyAny>> {
        self.channel.try_receive(py)
    }
}

impl Drop for ChannelReceiver {
    fn drop(&mut self) {
        Python::attach(|py| self.channel.rx_rem(py));
    }
}

#[pyclass(frozen, subclass, generic, module = "tonio._tonio")]
struct UnboundedChannelSender {
    channel: Arc<Channel>,
}

#[pymethods]
impl UnboundedChannelSender {
    #[new]
    fn new(channel: Py<PyUnboundedChannel>) -> Self {
        let inner = &channel.get().inner;
        inner.tx_add();
        Self { channel: inner.clone() }
    }

    // TODO: clone

    fn send(&self, py: Python, message: Py<PyAny>) -> PyResult<()> {
        self.channel.push(py, message, SendMode::Nowait)?;
        Ok(())
    }

    fn close(&self, py: Python) {
        self.channel.close(py);
    }
}

impl Drop for UnboundedChannelSender {
    fn drop(&mut self) {
        Python::attach(|py| self.channel.tx_rem(py));
    }
}

#[pyclass(frozen, subclass, generic, module = "tonio._tonio")]
struct UnboundedChannelReceiver {
    channel: Arc<Channel>,
}

#[pymethods]
impl UnboundedChannelReceiver {
    #[new]
    fn new(channel: Py<PyUnboundedChannel>) -> Self {
        let inner = &channel.get().inner;
        inner.rx_add();
        Self { channel: inner.clone() }
    }

    #[classattr]
    #[pyo3(name = "Closed")]
    fn _res_closed(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelClosed>()
    }

    #[classattr]
    #[pyo3(name = "Empty")]
    fn _res_empty(py: Python<'_>) -> Bound<'_, pyo3::types::PyType> {
        py.get_type::<ChannelEmpty>()
    }

    // TODO: clone

    fn readable(&self, py: Python) -> Option<Py<Event>> {
        self.channel.readable(py)
    }

    fn _receive(&self, py: Python) -> PyResult<ReceiveResult> {
        self.channel.receive(py)
    }

    fn receive_nowait(&self, py: Python) -> Py<PyAny> {
        self.channel.receive_nowait(py)
    }

    fn try_receive(&self, py: Python) -> PyResult<Py<PyAny>> {
        self.channel.try_receive(py)
    }
}

impl Drop for UnboundedChannelReceiver {
    fn drop(&mut self) {
        Python::attach(|py| self.channel.rx_rem(py));
    }
}

#[pyclass(frozen, module = "tonio._tonio")]
struct ChannelClosed;
#[pyclass(frozen, module = "tonio._tonio")]
struct ChannelEmpty;
#[pyclass(frozen, module = "tonio._tonio")]
struct ChannelFull;

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    module.add_class::<Lock>()?;
    module.add_class::<Semaphore>()?;
    module.add_class::<Barrier>()?;
    module.add_class::<LockCtx>()?;
    module.add_class::<SemaphoreCtx>()?;
    module.add_class::<PyChannel>()?;
    module.add_class::<ChannelSender>()?;
    module.add_class::<ChannelReceiver>()?;
    module.add_class::<PyUnboundedChannel>()?;
    module.add_class::<UnboundedChannelSender>()?;
    module.add_class::<UnboundedChannelReceiver>()?;
    module.add_class::<ChannelClosed>()?;
    module.add_class::<ChannelEmpty>()?;
    module.add_class::<ChannelFull>()?;

    Ok(())
}
