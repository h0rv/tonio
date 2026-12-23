use std::mem::MaybeUninit;

use httparse::{Header, Request, Status};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};

const MAX_HEADERS: usize = 512;
const MAX_WANTED: usize = 16;
const KNOWN_METHODS: usize = 8;

pyo3::create_exception!(
    tonio.http,
    HeadError,
    PyValueError,
    "The request head is malformed or breaks a limit."
);
pyo3::create_exception!(tonio.http, HeadTooLarge, HeadError, "The head is longer than max_head.");
pyo3::create_exception!(
    tonio.http,
    BodyTooLarge,
    HeadError,
    "Content-Length is above max_content_length."
);

fn is_ows(byte: &u8) -> bool {
    matches!(byte, b' ' | b'\t')
}

fn trim(mut value: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = value
        && is_ows(first)
    {
        value = rest;
    }
    while let [rest @ .., last] = value
        && is_ows(last)
    {
        value = rest;
    }
    value
}

fn parse_length(value: &[u8]) -> Option<u64> {
    let value = trim(value);
    if value.is_empty() {
        return None;
    }
    value.iter().try_fold(0u64, |total, &digit| {
        if !digit.is_ascii_digit() {
            return None;
        }
        total.checked_mul(10)?.checked_add(u64::from(digit - b'0'))
    })
}

fn known_method(method: &[u8]) -> Option<usize> {
    match method {
        b"GET" => Some(0),
        b"POST" => Some(1),
        b"PUT" => Some(2),
        b"DELETE" => Some(3),
        b"HEAD" => Some(4),
        b"OPTIONS" => Some(5),
        b"PATCH" => Some(6),
        b"CONNECT" => Some(7),
        _ => None,
    }
}

const KNOWN_NAMES: [&[u8]; KNOWN_METHODS] = [
    b"GET", b"POST", b"PUT", b"DELETE", b"HEAD", b"OPTIONS", b"PATCH", b"CONNECT",
];

#[pyclass(frozen, module = "tonio.http")]
pub struct Head {
    #[pyo3(get)]
    method: Py<PyBytes>,
    #[pyo3(get)]
    target: Py<PyBytes>,
    #[pyo3(get)]
    pub(crate) minor_version: u8,
    #[pyo3(get)]
    pub(crate) keep_alive: bool,
    #[pyo3(get)]
    pub(crate) content_length: Option<u64>,
    #[pyo3(get)]
    pub(crate) size: usize,
    // A transfer-encoding header was present. Only the io_uring driver asks.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) chunked: bool,
    #[pyo3(get)]
    headers: Py<PyTuple>,
    #[pyo3(get)]
    all_headers: Option<Py<PyTuple>>,
    query_at: Option<usize>,
}

#[pymethods]
impl Head {
    #[getter]
    fn path<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        let target = self.target.bind(py);
        match self.query_at {
            None => target.clone(),
            Some(at) => PyBytes::new(py, &target.as_bytes()[..at]),
        }
    }

    #[getter]
    fn query<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        let at = self.query_at?;
        Some(PyBytes::new(py, &self.target.bind(py).as_bytes()[at + 1..]))
    }
}

#[pyclass(frozen, module = "tonio.http")]
pub struct HeadParser {
    wanted: Vec<Box<[u8]>>,
    methods: [Py<PyBytes>; KNOWN_METHODS],
    max_head: usize,
    max_headers: usize,
    max_content_length: Option<u64>,
    all_headers: bool,
}

#[pymethods]
impl HeadParser {
    #[new]
    #[pyo3(signature = (wanted = Vec::new(), *, max_head = 16384, max_headers = 100, max_content_length = None, all_headers = false))]
    fn new(
        py: Python<'_>,
        wanted: Vec<String>,
        max_head: usize,
        max_headers: usize,
        max_content_length: Option<u64>,
        all_headers: bool,
    ) -> PyResult<Self> {
        if wanted.len() > MAX_WANTED {
            return Err(PyValueError::new_err(format!("at most {MAX_WANTED} wanted headers")));
        }
        if max_headers == 0 || max_headers > MAX_HEADERS {
            return Err(PyValueError::new_err(format!("max_headers must be 1 to {MAX_HEADERS}")));
        }
        let mut names: Vec<Box<[u8]>> = Vec::with_capacity(wanted.len());
        for name in &wanted {
            let lower = name.to_ascii_lowercase().into_bytes();
            let valid = !lower.is_empty()
                && lower
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(b));
            if !valid || names.iter().any(|seen| **seen == *lower) {
                return Err(PyValueError::new_err(format!("bad or repeated header name {name:?}")));
            }
            names.push(lower.into_boxed_slice());
        }
        Ok(Self {
            wanted: names,
            methods: KNOWN_NAMES.map(|name| PyBytes::new(py, name).unbind()),
            max_head,
            max_headers,
            max_content_length,
            all_headers,
        })
    }

    #[pyo3(signature = (buf, start = 0))]
    fn parse(&self, py: Python<'_>, buf: &Bound<'_, PyBytes>, start: usize) -> PyResult<Option<Head>> {
        self.read(py, buf, start)
    }
}

impl HeadParser {
    fn read(&self, py: Python<'_>, buf: &Bound<'_, PyBytes>, start: usize) -> PyResult<Option<Head>> {
        let Some(data) = buf.as_bytes().get(start..) else {
            return Err(PyValueError::new_err("start is past the end of buf"));
        };
        self.read_slice(py, data)
    }

    pub(crate) fn read_slice(&self, py: Python<'_>, data: &[u8]) -> PyResult<Option<Head>> {
        let mut storage = [const { MaybeUninit::<Header<'_>>::uninit() }; MAX_HEADERS];
        let mut request = Request::new(&mut []);
        let size = match request.parse_with_uninit_headers(data, &mut storage[..self.max_headers]) {
            Ok(Status::Complete(size)) => size,
            Ok(Status::Partial) if data.len() > self.max_head => {
                return Err(HeadTooLarge::new_err("head is too large"));
            }
            Ok(Status::Partial) => return Ok(None),
            Err(error) => return Err(HeadError::new_err(error.to_string())),
        };
        if size > self.max_head {
            return Err(HeadTooLarge::new_err("head is too large"));
        }
        let (Some(method), Some(target), Some(minor_version)) = (request.method, request.path, request.version) else {
            return Err(HeadError::new_err("incomplete request line"));
        };
        // httparse hands the target back as &str even when it holds bytes above 0x7f, so take the
        // bytes by position and never treat it as text.
        let at = target.as_ptr() as usize - data.as_ptr() as usize;
        let target = &data[at..at + target.len()];

        let mut first: [Option<&[u8]>; MAX_WANTED] = [None; MAX_WANTED];
        let mut repeated = 0u32;
        let mut content_length = None;
        let mut transfer_coding = false;
        let (mut close, mut keep) = (false, false);
        for header in request.headers.iter() {
            let name = header.name.as_bytes();
            match name.len() {
                14 if name.eq_ignore_ascii_case(b"content-length") => {
                    let length =
                        parse_length(header.value).ok_or_else(|| HeadError::new_err("invalid content-length"))?;
                    if content_length.replace(length).is_some() {
                        return Err(HeadError::new_err("repeated content-length"));
                    }
                    if self.max_content_length.is_some_and(|limit| length > limit) {
                        return Err(BodyTooLarge::new_err("body is too large"));
                    }
                }
                17 if name.eq_ignore_ascii_case(b"transfer-encoding") => transfer_coding = true,
                10 if name.eq_ignore_ascii_case(b"connection") => {
                    for token in header.value.split(|&b| b == b',') {
                        let token = trim(token);
                        close |= token.eq_ignore_ascii_case(b"close");
                        keep |= token.eq_ignore_ascii_case(b"keep-alive");
                    }
                }
                _ => {}
            }
            for (slot, wanted) in self.wanted.iter().enumerate() {
                if wanted.eq_ignore_ascii_case(name) {
                    match first[slot] {
                        None => first[slot] = Some(trim(header.value)),
                        Some(_) => repeated |= 1 << slot,
                    }
                }
            }
        }
        if transfer_coding && content_length.is_some() {
            return Err(HeadError::new_err("both transfer-encoding and content-length"));
        }

        let values = PyTuple::new(
            py,
            self.wanted.iter().enumerate().map(|(slot, wanted)| {
                if repeated & (1 << slot) != 0 {
                    // RFC 9110 5.3: repeated fields combine into one comma separated value.
                    let joined: Vec<u8> = request
                        .headers
                        .iter()
                        .filter(|h| wanted.eq_ignore_ascii_case(h.name.as_bytes()))
                        .map(|h| trim(h.value))
                        .collect::<Vec<_>>()
                        .join(&b", "[..]);
                    Some(PyBytes::new(py, &joined))
                } else {
                    first[slot].map(|value| PyBytes::new(py, value))
                }
            }),
        )?;
        let all_headers = if self.all_headers {
            let pairs = request
                .headers
                .iter()
                .map(|h| {
                    PyTuple::new(
                        py,
                        [PyBytes::new(py, h.name.as_bytes()), PyBytes::new(py, trim(h.value))],
                    )
                })
                .collect::<PyResult<Vec<_>>>()?;
            Some(PyTuple::new(py, pairs)?.unbind())
        } else {
            None
        };

        let method_object = match known_method(method.as_bytes()) {
            Some(index) => self.methods[index].clone_ref(py),
            None => PyBytes::new(py, method.as_bytes()).unbind(),
        };
        Ok(Some(Head {
            method: method_object,
            target: PyBytes::new(py, target).unbind(),
            minor_version,
            keep_alive: !close && (minor_version == 1 || keep),
            content_length,
            size,
            chunked: transfer_coding,
            headers: values.unbind(),
            all_headers,
            query_at: target.iter().position(|&b| b == b'?'),
        }))
    }
}

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    let py = module.py();
    module.add_class::<Head>()?;
    module.add_class::<HeadParser>()?;
    module.add("HeadError", py.get_type::<HeadError>())?;
    module.add("HeadTooLarge", py.get_type::<HeadTooLarge>())?;
    module.add("BodyTooLarge", py.get_type::<BodyTooLarge>())?;
    Ok(())
}
