//! The worker's log: one JSON object a line on stderr, with the fields of
//! PROTOCOL §9.1, at the level and format the platform sets.

use std::io::stderr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use mftik_rt::log::{Field, Level, Logger, SDK_VERSION, Value, parse_format, parse_level};

/// Do not write a credential, or anything from `params` that can be one.
#[derive(Clone)]
pub struct Log(Arc<Logger>);

impl Log {
    pub(crate) fn new(component: &str, version: &str) -> Self {
        let env = |name| std::env::var(name).unwrap_or_default();
        Self(Arc::new(Logger {
            min: parse_level(&env("MFTIKO_LOG_LEVEL")),
            style: parse_format(&env("MFTIKO_LOG_FORMAT")),
            no_color: std::env::var_os("NO_COLOR").is_some(),
            component: component.to_owned(),
            version: version.to_owned(),
            commit: String::new(),
            sdk_version: SDK_VERSION.to_owned(),
            session_id: None,
        }))
    }

    pub fn emit(&self, level: Level, message: &str, fields: &[Field]) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now_ns = now.map_or(0, |d| d.as_nanos() as i64);
        self.0
            .write(level, message, fields, now_ns, &mut stderr().lock());
    }

    pub fn info(&self, message: &str) {
        self.emit(Level::Info, message, &[]);
    }

    pub fn warn(&self, message: &str, error: &str) {
        let error = Field {
            name: "error".to_owned(),
            value: Value::Str(error.to_owned()),
        };
        self.emit(Level::Warn, message, &[error]);
    }
}
