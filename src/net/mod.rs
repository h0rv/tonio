use pyo3::prelude::*;

#[cfg(target_os = "linux")]
mod native;
mod socket;
mod tls;

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    #[cfg(target_os = "linux")]
    {
        module.add_class::<native::TcpLease>()?;
        module.add_class::<native::TcpIdle>()?;
        module.add_function(wrap_pyfunction!(native::_accept_tcp_batch, module)?)?;
        module.add_function(wrap_pyfunction!(native::_accept_tcp_one, module)?)?;
    }
    module.add_class::<socket::Socket>()?;
    module.add_class::<tls::TLSStream>()?;

    Ok(())
}
