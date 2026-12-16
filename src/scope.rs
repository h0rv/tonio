use pyo3::prelude::*;
use std::sync::{Mutex, atomic};

use crate::events::{Event, Waiter};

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
        let event = Py::new(py, Event::new())?;
        let waiter = Py::new(py, Waiter::new_for_suspension())?;
        let mut finished: Vec<(Py<Waiter>, Py<Event>)> = Vec::new();
        // Either cancel/exit sees this child, or spawn closes it without scheduling it.
        {
            let mut state = self.state.lock().unwrap();
            if state.consumed > 1 || (self.immediate && state.cancelled) {
                return Ok(py.None());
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
        match pygen.call1((&event, waiter)) {
            Ok(coro) => Ok(coro.unbind()),
            Err(err) => {
                event.get().set(py);
                Err(err)
            }
        }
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

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    module.add_class::<PyGenScope>()?;
    module.add_class::<PyAsyncGenScope>()?;

    Ok(())
}
