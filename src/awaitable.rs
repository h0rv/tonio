//! Native awaitables that finish through `am_send` instead of raising `StopIteration`.
//!
//! PyO3 has no slot for `am_send`, so completing an operation would build, raise and catch a
//! `StopIteration` for every `await`. `PyIter_Send` and the `SEND` bytecode call `am_send` when
//! the type has one, and it can hand the result back directly. The slot is filled in right after
//! the class is created. The `__next__`, `send` and `throw` methods stay as the fallback for any
//! caller that iterates by hand.
use pyo3::{
    exceptions::PyStopIteration,
    ffi,
    PyClass,
    prelude::*,
    pyclass::boolean_struct::False,
};

/// One step of a native awaitable.
pub(crate) enum Poll {
    /// Hand this to the driver, normally a waiter to park on, and call again when it wakes.
    Wait(Py<PyAny>),
    /// The operation is done and this is the value of the `await`.
    Ready(Py<PyAny>),
}

impl Poll {
    /// The value for `__next__` and `send`, which signal completion with `StopIteration`.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn into_yield(self) -> PyResult<Py<PyAny>> {
        match self {
            Self::Wait(yielded) => Ok(yielded),
            Self::Ready(value) => Err(PyStopIteration::new_err(value)),
        }
    }
}

pub(crate) trait AwaitOp: PyClass<Frozen = False> {
    /// `sent` is the value the caller resumed with; most operations ignore it.
    fn poll_op(&mut self, py: Python<'_>, sent: Bound<'_, PyAny>) -> PyResult<Poll>;
}

/// Give `T` an `am_send` slot. Silently does nothing if the type has no async method table.
pub(crate) fn install_am_send<T: AwaitOp>(py: Python<'_>) {
    let tp = py.get_type::<T>().as_type_ptr();
    // SAFETY: `tp` is the live heap type PyO3 just created for `T`. Heap types always carry an
    // async method table, and this runs during module init, before any instance is awaited.
    unsafe {
        if let Some(table) = (*tp).tp_as_async.as_mut() {
            table.am_send = Some(am_send::<T>);
        }
    }
}

unsafe extern "C" fn am_send<T: AwaitOp>(
    slf: *mut ffi::PyObject,
    arg: *mut ffi::PyObject,
    result: *mut *mut ffi::PyObject,
) -> ffi::PySendResult {
    // SAFETY: CPython calls the slot with the thread attached.
    let py = unsafe { Python::assume_attached() };
    // SAFETY: `slf` is a live instance of `T`, borrowed from the caller for this call.
    let slf = unsafe { Bound::from_borrowed_ptr(py, slf) };
    let polled = match slf.cast::<T>() {
        Ok(op) => match op.try_borrow_mut() {
            Ok(mut op) => {
                // SAFETY: `arg` is a live object borrowed from the caller.
                let sent = unsafe { Bound::from_borrowed_ptr(py, arg) };
                op.poll_op(py, sent)
            }
            Err(err) => Err(err.into()),
        },
        Err(err) => Err(err.into()),
    };
    // SAFETY: `result` is the out pointer CPython passed in.
    unsafe {
        match polled {
            Ok(Poll::Wait(yielded)) => {
                *result = yielded.into_ptr();
                ffi::PySendResult::PYGEN_NEXT
            }
            Ok(Poll::Ready(value)) => {
                *result = value.into_ptr();
                ffi::PySendResult::PYGEN_RETURN
            }
            Err(err) => {
                *result = std::ptr::null_mut();
                err.restore(py);
                ffi::PySendResult::PYGEN_ERROR
            }
        }
    }
}
