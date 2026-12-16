use pyo3::prelude::*;

#[cfg(target_os = "linux")]
mod native;
#[cfg(target_os = "linux")]
mod tcp;
mod socket;
mod tls;

pub(crate) fn init_pymodule(module: &Bound<PyModule>) -> PyResult<()> {
    #[cfg(target_os = "linux")]
    {
        module.add_class::<native::TcpLease>()?;
        module.add_class::<native::TcpIdle>()?;
        module.add_class::<tcp::TcpStream>()?;
        module.add_class::<tcp::TcpListener>()?;
        module.add_class::<tcp::RecvOp>()?;
        module.add_class::<tcp::SendOp>()?;
        module.add_class::<tcp::AcceptOp>()?;
        crate::awaitable::install_am_send::<tcp::RecvOp>(module.py());
        crate::awaitable::install_am_send::<tcp::SendOp>(module.py());
        crate::awaitable::install_am_send::<tcp::AcceptOp>(module.py());
        module.add_function(wrap_pyfunction!(native::_accept_tcp_batch, module)?)?;
    }
    module.add_class::<socket::Socket>()?;
    module.add_class::<tls::TLSStream>()?;

    Ok(())
}
