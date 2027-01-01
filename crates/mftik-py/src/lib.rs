//! Python extension module `mftik._mftik`.
//!
//! The import package is pure Python (`python/mftik/`). This module binds
//! `mftik-rt` (the session runtime) and the proto and SDK types. Protocol
//! logic stays in `mftik-core` and IO stays in `mftik-rt` (E04-D001).

mod context;
mod error;
mod log;
mod md;
mod proto;
mod replay;
mod sdk;
mod strategy;
mod topic;
mod volume;

use mftik_rt::Strategy;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::wrap_pyfunction;

use crate::context::{PyBookView, PyContext, PyPoster};
use crate::error::ContextError;
use crate::log::PyLog;
use crate::replay::{_run_replay, PyReplayReport};
use crate::strategy::{LoadFailed, PyStrategy};
use crate::volume::{volume_read, volume_write};

pub use error::{context_error, read_error};
pub use proto::ToPyMessage;
pub use sdk::feed_to_py;

/// `mftik.Context` is only valid inside the hook that received it (E04-D005).
const CONTEXT_ERROR: &str = "mftik.Context is only valid inside the hook that received it";

/// `mftik.BookView` is only valid inside the hook that received it (E04-D005).
const BOOK_ERROR: &str = "mftik.BookView is only valid inside the hook that received it";

/// Register SDK types, proto wrappers, topics, and the error hierarchy on `module`.
pub fn init_module(py: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    error::register(py, module)?;
    sdk::register(py, module)?;
    proto::register(py, module)?;
    md::register(py, module)?;
    topic::register(module)?;
    Ok(())
}

#[pymodule]
#[pyo3(name = "_mftik")]
fn mftik(m: &Bound<'_, PyModule>) -> PyResult<()> {
    init_module(m.py(), m)?;
    m.add_class::<PyContext>()?;
    m.add_class::<PyPoster>()?;
    m.add_class::<PyBookView>()?;
    m.add_class::<PyLog>()?;
    m.add_class::<PyReplayReport>()?;
    m.add("log", PyLog { session_id: None })?;
    m.add_function(wrap_pyfunction!(volume_write, m)?)?;
    m.add_function(wrap_pyfunction!(volume_read, m)?)?;
    m.add_function(wrap_pyfunction!(_run, m)?)?;
    m.add_function(wrap_pyfunction!(_run_load_failed, m)?)?;
    m.add_function(wrap_pyfunction!(_registered_hooks, m)?)?;
    m.add_function(wrap_pyfunction!(_run_replay, m)?)?;
    m.add_function(wrap_pyfunction!(session_contracts, m)?)?;
    Ok(())
}

/// `Hello.contracts` of a session worker, the same list `c4::Config::session` sends.
pub(crate) fn session_contract_names() -> Vec<String> {
    mftik_core::c4::SESSION_CONTRACTS
        .iter()
        .map(|contract| (*contract).to_owned())
        .collect()
}

/// Session contracts for `python -m mftik.pack` (E04-07). Same source as Hello.
#[pyfunction]
fn session_contracts() -> Vec<String> {
    session_contract_names()
}

/// Hosts `strategy` until the process `_exit`s. `release` is `Hello.release`.
/// `version` and `commit` are the strategy's log fields (E06-D008).
#[pyfunction]
fn _run(
    py: Python<'_>,
    strategy: Py<PyAny>,
    release: String,
    version: String,
    commit: String,
) -> PyResult<()> {
    install_before_exit();
    mftik_rt::log::set_strategy_identity(&version, &commit);
    let strategy = PyStrategy::new(strategy);
    py.detach(move || enter(strategy, release));
    Ok(())
}

/// Enters the runtime with an OnInit failure. Import, construction, and the
/// `Strategy` check use this so the process still speaks Hello (E04-D012).
#[pyfunction]
fn _run_load_failed(py: Python<'_>, message: String, release: String) -> PyResult<()> {
    install_before_exit();
    py.detach(move || enter(LoadFailed { error: message }, release));
    Ok(())
}

/// Optional hooks [`mftik_rt::Strategy::handlers`] would register for `strategy`.
#[pyfunction]
fn _registered_hooks(strategy: Py<PyAny>) -> PyResult<Vec<String>> {
    let strategy = PyStrategy::new(strategy);
    let mut handlers = mftik_rt::Handlers::<PyStrategy>::default();
    strategy.handlers(&mut handlers);
    Ok(handlers
        .registered()
        .into_iter()
        .map(str::to_owned)
        .collect())
}

fn enter<S: mftik_rt::Strategy>(strategy: S, release: String) {
    mftik_rt::run(strategy, Some(release.as_str()));
}

fn install_before_exit() {
    replay::mark_session();
    mftik_rt::exit::set_before_exit(before_exit);
}

/// Flushes Python's stdout and stderr. Skips when a hook is on the stack:
/// that thread holds the GIL, and attaching here would deadlock (E04-D002).
/// `HUNG` never reaches this callback.
fn before_exit(code: i32) {
    if code == mftik_core::c4::EXIT_HUNG || context::hook_depth() != 0 {
        return;
    }
    Python::attach(flush_streams);
}

fn flush_streams(py: Python<'_>) {
    let Ok(sys) = py.import("sys") else {
        return;
    };
    for name in ["stdout", "stderr"] {
        if let Ok(stream) = sys.getattr(name) {
            let _ = stream.call_method0("flush");
        }
    }
}

pub(crate) fn invalid_context() -> PyErr {
    ContextError::new_err(CONTEXT_ERROR)
}

pub(crate) fn invalid_book() -> PyErr {
    ContextError::new_err(BOOK_ERROR)
}

pub(crate) fn describe(py: Python<'_>, err: &PyErr) -> String {
    let name = err
        .get_type(py)
        .name()
        .ok()
        .and_then(|value| value.extract::<String>().ok())
        .unwrap_or_else(|| "Exception".to_owned());
    let text = err
        .value(py)
        .str()
        .and_then(|value| value.extract::<String>())
        .unwrap_or_default();
    format!("{name}: {text}")
}

/// Writes the traceback to stderr without treating `SystemExit` as an exit.
///
/// The type, value, and traceback are passed separately. On Python 3.11 PyO3
/// keeps the traceback off the exception value, so printing the value alone
/// drops the stack.
pub(crate) fn write_traceback(py: Python<'_>, err: &PyErr) {
    let Ok(traceback) = py.import("traceback") else {
        return;
    };
    let tb = err.traceback(py).map(|traceback| traceback.into_any());
    let _ = traceback.call_method1("print_exception", (err.get_type(py), err.value(py), tb));
}

pub(crate) fn require_callable(py: Python<'_>, callback: &Py<PyAny>) -> PyResult<()> {
    if callback.bind(py).is_callable() {
        Ok(())
    } else {
        Err(PyTypeError::new_err("expected a callable"))
    }
}

/// One interpreter for every `mftik-py` test. Registration and conversion both
/// install modules, and a test that drops the GIL can interleave with another.
#[cfg(test)]
pub(crate) fn lock_python_tests() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|err| err.into_inner())
}

#[cfg(test)]
mod session_contract_tests {
    #[test]
    fn session_contracts_match_hello() {
        let config = mftik_core::c4::Config::session("release", 1);
        assert_eq!(config.contracts, crate::session_contract_names());
    }
}

#[cfg(test)]
mod hook_tests;

#[cfg(test)]
mod tests;
