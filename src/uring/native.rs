//! HTTP/1.1 connections that the driver answers itself.
//!
//! A receive that holds exactly one complete request which keeps its connection open costs one
//! call into Python, the handler, and the connection owns no Python object. Everything else (a
//! request in parts, pipelining, a malformed or chunked request, a close, bytes or an end of file
//! while a reply is pending, a full send queue) goes to a protocol object that `adopt` makes at
//! that moment. It gets the same bytes, and the connection stays with it from then on, so only
//! the ordinary case is written twice.
use super::{
    api::{frame, queue},
    driver::{attach, inner, report},
    *,
};
use crate::http::{Head, HeadParser};

pub(super) struct Http {
    pub parser: Py<HeadParser>,
    //: handler(head, body) returns (status, payload), or anything else for `park`
    pub handler: Py<PyAny>,
    //: adopt(transport, busy) returns the protocol that takes a connection over
    pub adopt: Py<PyAny>,
    //: park(exchange, reply) arranges a later `exchange.answer(reply, close)` or `exchange.abort()`
    pub park: Py<PyAny>,
    //: exceptions from the handler that close the connection without a traceback
    pub expected: Py<PyAny>,
}

impl Http {
    /// Answer `data` if it is one ordinary request. False leaves everything to `adopt`.
    pub(super) fn serve(&self, py: Python<'_>, data: &[u8], slot: u32, gn: u32) -> bool {
        //: a refused head is parsed again by the protocol, which knows how to refuse it
        let Ok(Some(head)) = self.parser.get().read_slice(py, data) else {
            return false;
        };
        let rest = &data[head.size..];
        if head.chunked
            || !head.keep_alive
            || head.minor_version != 1
            || rest.len() as u64 != head.content_length.unwrap_or(0)
        {
            return false;
        }
        inner(|r| r.stats.http_direct += 1);
        let body = PyBytes::new(py, rest);
        let reply = match Bound::new(py, head).and_then(|head| self.call(py, &head, &body)) {
            Ok(reply) => reply,
            Err(err) => {
                if !err.is_instance(py, self.expected.bind(py)) {
                    report(py, err);
                }
                lose(slot, gn);
                return true;
            }
        };
        let sent = match reply.cast::<PyTuple>() {
            Ok(parts) => send(py, slot, gn, parts, false),
            Err(_) => self.wait(py, &reply, slot, gn),
        };
        if let Err(err) = sent {
            report(py, err);
            lose(slot, gn);
        }
        true
    }

    fn call<'py>(&self, py: Python<'py>, head: &Bound<'py, Head>, body: &Bound<'py, PyBytes>) -> PyResult<Bound<'py, PyAny>> {
        let args = [head.as_ptr(), body.as_ptr()];
        // SAFETY: all pointers are live objects. The call borrows them and returns a new reference or null.
        unsafe {
            let res = ffi::PyObject_Vectorcall(self.handler.as_ptr(), args.as_ptr(), args.len(), std::ptr::null_mut());
            Bound::from_owned_ptr_or_err(py, res)
        }
    }

    fn wait(&self, py: Python<'_>, reply: &Bound<'_, PyAny>, slot: u32, gn: u32) -> PyResult<()> {
        let exchange = Py::new(py, HttpExchange { slot, gn, home: thread_mark() })?;
        //: before the call, because the reply may already be there
        inner(|r| {
            if r.conn_live(slot, gn) {
                r.conns[slot as usize].data_to = DataTo::HttpBusy;
            }
        });
        self.park.bind(py).call1((exchange, reply)).map(drop)
    }
}

/// Give a connection a protocol object, which gets all its events from now on.
pub(super) fn adopt(py: Python<'_>, http: &Http, slot: u32, gn: u32) -> bool {
    let busy = inner(|r| {
        r.stats.http_adopted += 1;
        let c = &mut r.conns[slot as usize];
        std::mem::take(&mut c.data_to) == DataTo::HttpBusy
    });
    attach(py, |transport| http.adopt.bind(py).call1((transport, busy)), slot, gn)
        && inner(|r| !r.conns[slot as usize].closing)
}

/// The same value for every call on one thread, and different for threads that live at the same time.
fn thread_mark() -> usize {
    RING.with(|cell| std::ptr::from_ref(cell).addr())
}

fn send(py: Python<'_>, slot: u32, gn: u32, parts: &Bound<'_, PyTuple>, close: bool) -> PyResult<()> {
    if parts.len() != 2 {
        return Err(PyValueError::new_err(format!("a reply has 2 parts, this one has {}", parts.len())));
    }
    let (status, payload) = (parts.get_item(0)?, parts.get_item(1)?);
    let data = frame(py, status.cast::<PyBytes>()?, payload.cast::<PyBytes>()?, close)?;
    queue(slot, gn, data.unbind())
}

fn lose(slot: u32, gn: u32) {
    try_with(|r| {
        if r.conn_live(slot, gn) {
            r.lose(slot, None);
        }
    });
}

/// The place of one pending reply. Valid only on the runtime thread.
#[pyclass(frozen, module = "tonio._tonio")]
pub(crate) struct HttpExchange {
    slot: u32,
    gn: u32,
    home: usize,
}

enum Owner {
    Gone,
    Driver,
    Protocol(Py<PyAny>),
}

#[pymethods]
impl HttpExchange {
    /// Send the pending reply, once. Does nothing when the client has gone. A bad reply is printed
    /// and closes its connection only, because the caller may be answering many in a row.
    fn answer(&self, py: Python<'_>, reply: &Bound<'_, PyAny>, close: bool) -> PyResult<()> {
        self.check_thread()?;
        let owner = try_with(|r| {
            if !r.conn_live(self.slot, self.gn) {
                return Owner::Gone;
            }
            let c = &mut r.conns[self.slot as usize];
            if let Some(proto) = &c.proto {
                return Owner::Protocol(proto.clone_ref(py));
            }
            if c.dead || c.data_to != DataTo::HttpBusy {
                return Owner::Gone;
            }
            c.data_to = DataTo::Http;
            Owner::Driver
        })
        .unwrap_or(Owner::Gone);
        match owner {
            Owner::Gone => Ok(()),
            Owner::Protocol(proto) => proto.bind(py).call_method1("answer", (reply, close)).map(drop),
            Owner::Driver => {
                if let Err(err) = self.send_any(py, reply, close) {
                    err.print(py);
                    lose(self.slot, self.gn);
                } else if close {
                    try_with(|r| {
                        if r.conn_live(self.slot, self.gn) {
                            r.close_after_flush(self.slot);
                        }
                    });
                }
                Ok(())
            }
        }
    }

    /// Close the connection without a reply.
    fn abort(&self) -> PyResult<()> {
        self.check_thread()?;
        lose(self.slot, self.gn);
        Ok(())
    }
}

impl HttpExchange {
    //: a ring that is closed already is no error, but on another thread the reply would get lost silently
    fn check_thread(&self) -> PyResult<()> {
        if self.home == thread_mark() { Ok(()) } else { Err(not_here()) }
    }

    fn send_any(&self, py: Python<'_>, reply: &Bound<'_, PyAny>, close: bool) -> PyResult<()> {
        if let Ok(parts) = reply.cast::<PyTuple>() {
            return send(py, self.slot, self.gn, parts, close);
        }
        let parts = reply.try_iter()?.collect::<PyResult<Vec<_>>>()?;
        send(py, self.slot, self.gn, &PyTuple::new(py, parts)?, close)
    }
}
