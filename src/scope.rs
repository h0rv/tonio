use pyo3::prelude::*;
use std::sync::{Mutex, atomic};

use crate::{
    errors::CancelledError,
    events::{Event, Waiter},
};

#[pyclass(frozen, subclass, module = "tonio._tonio")]
struct PyGenScope {
    stack: Mutex<Vec<(Py<Waiter>, Py<Event>)>>,
    waiter: Mutex<Option<Py<Waiter>>>,
    consumed: atomic::AtomicU8,
    cancelled: atomic::AtomicBool,
    cancel_on_exc: bool,
}

#[pymethods]
impl PyGenScope {
    #[new]
    #[pyo3(signature = (cancel_on_exc = false))]
    fn new(cancel_on_exc: bool) -> Self {
        Self {
            stack: Mutex::new(Vec::new()),
            waiter: Mutex::new(None),
            consumed: 0.into(),
            cancelled: false.into(),
            cancel_on_exc,
        }
    }

    fn _incr(&self, from: u8, exc: bool) -> bool {
        if self
            .consumed
            .compare_exchange(from, from + 1, atomic::Ordering::Relaxed, atomic::Ordering::Relaxed)
            .is_ok()
        {
            if exc && self.cancel_on_exc {
                self.cancel();
            }
            return true;
        }
        false
    }

    fn _track(&self, pygen: Bound<PyAny>) -> PyResult<Py<PyAny>> {
        if self.consumed.load(atomic::Ordering::Relaxed) > 1 {
            return Ok(pygen.py().None());
        }
        let py = pygen.py();
        let event = Py::new(py, Event::new()).unwrap();
        let waiter = Py::new(py, Waiter::new_for_suspension()).unwrap();
        let coro = pygen.call1((event.clone_ref(py), waiter.clone_ref(py)))?.unbind();
        let mut guard = self.stack.lock().unwrap();
        guard.push((waiter, event));
        Ok(coro)
    }

    fn _exit(&self, py: Python) -> PyResult<Py<Waiter>> {
        let mut guard = self.waiter.lock().unwrap();
        if guard.is_some() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("Scope already consumed"));
        }
        let stack = {
            let mut stack = self.stack.lock().unwrap();
            std::mem::take(&mut *stack)
        };
        let mut events = Vec::with_capacity(stack.len());
        let cancelled = self.cancelled.load(atomic::Ordering::Acquire);
        for (waiter, event) in stack {
            let revent = event.get();
            if cancelled && !revent.is_set() {
                revent.set(py);
                waiter.get().abort_pygen(py);
            }
            events.push(event);
        }
        let waiter = Py::new(py, Waiter::new(events, None)).unwrap();
        *guard = Some(waiter.clone_ref(py));
        Ok(waiter)
    }

    fn cancel(&self) -> bool {
        self.cancelled
            .compare_exchange(false, true, atomic::Ordering::Release, atomic::Ordering::Relaxed)
            .is_ok()
    }
}

#[pyclass(frozen, subclass, module = "tonio._tonio")]
struct PyAsyncGenScope {
    state: Mutex<AsyncScopeState>,
    cancel_on_exc: bool,
    immediate: bool,
}

#[derive(Default)]
struct AsyncScopeState {
    stack: Vec<(Py<Waiter>, Py<Event>)>,
    prune_at: usize,
    consumed: u8,
    joining: bool,
    cancelled: bool,
}

impl PyAsyncGenScope {
    /// Register one more child. `None` means the scope no longer accepts children.
    fn track(&self, py: Python) -> PyResult<Option<(Py<Event>, Py<Waiter>)>> {
        let event = Py::new(py, Event::new())?;
        let waiter = Py::new(py, Waiter::new_for_suspension())?;
        let mut finished: Vec<(Py<Waiter>, Py<Event>)> = Vec::new();
        // Either cancel/exit sees this child, or spawn closes it without scheduling it.
        {
            let mut state = self.state.lock().unwrap();
            if state.consumed > 1 || (self.immediate && state.cancelled) {
                return Ok(None);
            }
            // A long-lived scope, such as a server, must not keep every finished child.
            if state.stack.len() >= state.prune_at.max(64) {
                let (live, done) = std::mem::take(&mut state.stack)
                    .into_iter()
                    .partition(|(_, event)| !event.get().is_set());
                state.stack = live;
                state.prune_at = state.stack.len() * 2;
                finished = done;
            }
            state.stack.push((waiter.clone_ref(py), event.clone_ref(py)));
        }
        drop(finished);
        Ok(Some((event, waiter)))
    }

    fn cancelled_now(&self) -> bool {
        self.immediate && self.state.lock().unwrap().cancelled
    }
}

#[pymethods]
impl PyAsyncGenScope {
    #[new]
    #[pyo3(signature = (cancel_on_exc = false, *, immediate = false))]
    fn new(cancel_on_exc: bool, immediate: bool) -> Self {
        Self {
            state: Mutex::default(),
            cancel_on_exc,
            immediate,
        }
    }

    fn _incr(&self, py: Python, from: u8, exc: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.consumed != from {
            return false;
        }
        state.consumed += 1;
        drop(state);
        if exc && self.cancel_on_exc {
            self.cancel(py);
        }
        true
    }

    fn _track(&self, pygen: Bound<PyAny>) -> PyResult<Py<PyAny>> {
        let py = pygen.py();
        let Some((event, waiter)) = self.track(py)? else {
            return Ok(py.None());
        };
        match pygen.call1((&event, waiter)) {
            Ok(coro) => Ok(coro.unbind()),
            Err(err) => {
                event.get().set(py);
                Err(err)
            }
        }
    }

    /// Run `coro` as a child of this scope. `on_done` runs once the child has finished or been
    /// cancelled, before the scope counts it as joined. `on_error` receives a failure that is not
    /// a cancellation instead of letting it escape the child.
    #[pyo3(signature = (coro, *, on_error = None, on_done = None))]
    fn spawn(
        slf: &Bound<'_, Self>,
        coro: Bound<'_, PyAny>,
        on_error: Option<Py<PyAny>>,
        on_done: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let py = slf.py();
        let Some((event, waiter)) = slf.get().track(py)? else {
            let closed = close_unstarted(&coro);
            if let Some(on_done) = on_done {
                on_done.call0(py)?;
            }
            return closed;
        };
        // SAFETY: the pointer comes from a live bound object.
        let driven = if unsafe { pyo3::ffi::PyCoro_CheckExact(coro.as_ptr()) != 0 || pyo3::ffi::PyIter_Check(coro.as_ptr()) != 0 } {
            coro.unbind()
        } else {
            match coro.call_method0(pyo3::intern!(py, "__await__")) {
                Ok(iterator) => iterator.unbind(),
                Err(err) => {
                    event.get().set(py);
                    if let Some(on_done) = on_done {
                        on_done.call0(py)?;
                    }
                    return Err(err);
                }
            }
        };
        let child = Py::new(
            py,
            ScopeChild {
                scope: slf.clone().unbind(),
                coro: driven,
                waiter: Some(waiter),
                event,
                on_error,
                on_done,
                phase: Phase::Start,
            },
        )?;
        crate::get_runtime(py)?.get()._spawn_pyasyncgen(py, child.into_any());
        Ok(())
    }

    fn _exit(&self, py: Python) -> PyResult<Option<Py<Waiter>>> {
        let mut state = self.state.lock().unwrap();
        if state.joining {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("Scope already consumed"));
        }
        state.joining = true;
        if self.immediate {
            // An empty waiter installs a new checkpoint, losing the caller's cancellation.
            if state.stack.is_empty() {
                return Ok(None);
            }
            // Keep checkpoints reachable for cancel() until the wrappers finish.
            let events = state.stack.iter().map(|(_, event)| event.clone_ref(py)).collect();
            drop(state);
            return Py::new(py, Waiter::new(events, None)).map(Some);
        }
        let stack = std::mem::take(&mut state.stack);
        let cancelled = state.cancelled;
        drop(state);
        let mut events = Vec::with_capacity(stack.len());
        for (waiter, event) in stack {
            let revent = event.get();
            if cancelled && !revent.is_set() {
                revent.set(py);
                waiter.get().abort_pyasyncgen(py);
            }
            events.push(event);
        }
        Py::new(py, Waiter::new(events, None)).map(Some)
    }

    fn _pending(&self, py: Python) -> PyResult<Option<Py<Waiter>>> {
        let state = self.state.lock().unwrap();
        let events: Vec<_> = state
            .stack
            .iter()
            .filter(|(_, event)| !event.get().is_set())
            .map(|(_, event)| event.clone_ref(py))
            .collect();
        drop(state);
        if events.is_empty() {
            return Ok(None);
        }
        Py::new(py, Waiter::new(events, None)).map(Some)
    }

    fn _finish(&self) {
        if self.immediate {
            let stack = std::mem::take(&mut self.state.lock().unwrap().stack);
            drop(stack);
        }
    }

    #[getter]
    fn _cancelled(&self) -> bool {
        self.immediate && self.state.lock().unwrap().cancelled
    }

    fn cancel(&self, py: Python) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.cancelled {
            return false;
        }
        state.cancelled = true;
        if self.immediate {
            let pending: Vec<_> = state
                .stack
                .iter()
                .filter(|(_, event)| !event.get().is_set())
                .map(|(waiter, _)| waiter.clone_ref(py))
                .collect();
            drop(state);
            for waiter in pending {
                waiter.get().abort_pyasyncgen(py);
            }
        }
        true
    }
}

/// A coroutine that was never started must be closed, or Python warns that it was never awaited.
fn close_unstarted(coro: &Bound<'_, PyAny>) -> PyResult<()> {
    // SAFETY: the pointer comes from a live bound object.
    if unsafe { pyo3::ffi::PyCoro_CheckExact(coro.as_ptr()) } != 0 {
        coro.call_method0(pyo3::intern!(coro.py(), "close"))?;
    }
    Ok(())
}

fn stop_when_finished(step: PyResult<Option<Py<PyAny>>>) -> PyResult<Py<PyAny>> {
    step?.ok_or_else(|| pyo3::exceptions::PyStopIteration::new_err(()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Start,
    Waiting,
    Running,
    Done,
}

enum Input<'py> {
    Send(Bound<'py, PyAny>),
    Throw(Bound<'py, PyAny>),
}

/// The task that drives one child of a scope. It first parks on the scope's checkpoint so that a
/// cancel can reach whatever the child waits on, then runs the child's coroutine to the end.
#[pyclass(module = "tonio._tonio")]
struct ScopeChild {
    scope: Py<PyAsyncGenScope>,
    coro: Py<PyAny>,
    waiter: Option<Py<Waiter>>,
    event: Py<Event>,
    on_error: Option<Py<PyAny>>,
    on_done: Option<Py<PyAny>>,
    phase: Phase,
}

impl crate::awaitable::AwaitOp for ScopeChild {
    fn poll_op(&mut self, py: Python<'_>, sent: Bound<'_, PyAny>) -> PyResult<crate::awaitable::Poll> {
        // Throws arrive through `throw`, not here.
        Ok(match self.step(py, Input::Send(sent))? {
            Some(yielded) => crate::awaitable::Poll::Wait(yielded),
            None => crate::awaitable::Poll::Ready(py.None()),
        })
    }
}

impl ScopeChild {
    /// Run the completion hook, then release the scope's join. The first failure wins.
    fn finish(&mut self, py: Python) -> PyResult<()> {
        if self.phase == Phase::Done {
            return Ok(());
        }
        let started = self.phase == Phase::Running;
        self.phase = Phase::Done;
        let mut result = if started {
            Ok(())
        } else {
            close_unstarted(self.coro.bind(py))
        };
        if let Some(on_done) = self.on_done.take()
            && let Err(err) = on_done.call0(py)
            && result.is_ok()
        {
            result = Err(err);
        }
        self.event.get().set(py);
        result
    }

    fn failed(&mut self, py: Python, err: PyErr) -> PyResult<Option<Py<PyAny>>> {
        if err.is_instance_of::<CancelledError>(py) {
            return self.finish(py).map(|()| None);
        }
        let Some(on_error) = self.on_error.take() else {
            let _ = self.finish(py);
            return Err(err);
        };
        let handled = on_error.call1(py, (err.value(py),));
        let finished = self.finish(py);
        handled.and(finished).map(|_| None)
    }

    fn step(&mut self, py: Python, input: Input<'_>) -> PyResult<Option<Py<PyAny>>> {
        match (self.phase, input) {
            (Phase::Done, Input::Send(_)) => Ok(None),
            (Phase::Done, Input::Throw(exc)) => Err(PyErr::from_value(exc)),
            (Phase::Start, Input::Send(_)) => {
                self.phase = Phase::Waiting;
                Ok(self.waiter.take().map(Py::into_any))
            }
            (Phase::Start | Phase::Waiting, Input::Throw(exc)) => self.failed(py, PyErr::from_value(exc)),
            (Phase::Waiting, Input::Send(_)) => {
                // The first resume may already have been queued when cancel() ran.
                if self.scope.get().cancelled_now() {
                    return self.finish(py).map(|()| None);
                }
                self.phase = Phase::Running;
                self.run_inner(py, py.None().into_bound(py))
            }
            (Phase::Running, Input::Send(value)) => self.run_inner(py, value),
            (Phase::Running, Input::Throw(exc)) => {
                let thrown = self.coro.bind(py).call_method1(pyo3::intern!(py, "throw"), (exc,));
                match thrown {
                    Ok(next) => Ok(Some(next.unbind())),
                    Err(err) if err.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) => {
                        self.finish(py).map(|()| None)
                    }
                    Err(err) => self.failed(py, err),
                }
            }
        }
    }

    fn run_inner(&mut self, py: Python, value: Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
        let mut ret = std::ptr::null_mut::<pyo3::ffi::PyObject>();
        // SAFETY: both pointers are live for the call; PyIter_Send hands back a new reference
        // in `ret` for PYGEN_NEXT and PYGEN_RETURN and none for PYGEN_ERROR.
        let sent = unsafe { pyo3::ffi::PyIter_Send(self.coro.as_ptr(), value.as_ptr(), &raw mut ret) };
        match sent {
            // SAFETY: PYGEN_NEXT yields an owned reference.
            pyo3::ffi::PySendResult::PYGEN_NEXT => Ok(Some(unsafe { Bound::from_owned_ptr(py, ret) }.unbind())),
            pyo3::ffi::PySendResult::PYGEN_RETURN => {
                // SAFETY: PYGEN_RETURN yields an owned reference to the return value, which we drop.
                drop(unsafe { Bound::from_owned_ptr(py, ret) });
                self.finish(py).map(|()| None)
            }
            pyo3::ffi::PySendResult::PYGEN_ERROR => {
                let err = PyErr::fetch(py);
                self.failed(py, err)
            }
        }
    }
}

#[pymethods]
impl ScopeChild {
    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.step(py, Input::Send(py.None().into_bound(py)))
    }

    // A finished child must raise StopIteration here. Returning None would read as a bare yield,
    // and the driver would resume the child again with the same value, forever.
    fn send<'py>(&mut self, py: Python<'py>, value: Bound<'py, PyAny>) -> PyResult<Py<PyAny>> {
        stop_when_finished(self.step(py, Input::Send(value)))
    }

    fn throw<'py>(&mut self, py: Python<'py>, value: Bound<'py, PyAny>) -> PyResult<Py<PyAny>> {
        stop_when_finished(self.step(py, Input::Throw(value)))
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if self.phase == Phase::Running {
            self.coro.bind(py).call_method0(pyo3::intern!(py, "close"))?;
        }
        self.finish(py)
    }
}

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    module.add_class::<PyGenScope>()?;
    module.add_class::<PyAsyncGenScope>()?;
    module.add_class::<ScopeChild>()?;
    crate::awaitable::install_am_send::<ScopeChild>(module.py());

    Ok(())
}
