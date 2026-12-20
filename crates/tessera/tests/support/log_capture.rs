use std::sync::{Arc, LazyLock, Mutex, MutexGuard, RwLock};

use tessera::observability::{
    EnvLogger, LogFormat, build_logger, format_record_json, format_record_text,
};

struct ActiveCapture {
    filter: EnvLogger,
    format: LogFormat,
    lines: Arc<Mutex<Vec<String>>>,
}

static ACTIVE: LazyLock<RwLock<Option<ActiveCapture>>> = LazyLock::new(|| RwLock::new(None));
static SERIAL: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
static SWITCHABLE: SwitchableLogger = SwitchableLogger;
static INSTALLED: LazyLock<()> = LazyLock::new(|| {
    log::set_logger(&SWITCHABLE).expect("install test log capture");
    log::set_max_level(log::LevelFilter::Trace);
});

struct SwitchableLogger;

impl log::Log for SwitchableLogger {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        ACTIVE
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|cap| cap.filter.enabled(metadata))
    }

    fn log(&self, record: &log::Record<'_>) {
        let guard = ACTIVE.read().unwrap();
        if let Some(cap) = guard.as_ref()
            && cap.filter.matches(record)
        {
            let line = match cap.format {
                LogFormat::Text => format_record_text(record),
                LogFormat::Json => format_record_json(record),
            };
            cap.lines.lock().unwrap().push(line);
        }
    }

    fn flush(&self) {}
}

pub struct LogCapture {
    lines: Arc<Mutex<Vec<String>>>,
    _serial: Option<MutexGuard<'static, ()>>,
}

impl LogCapture {
    /// Install capture for synchronous tests, serializing concurrent tests in
    /// the same binary with a mutex.
    #[allow(dead_code)]
    pub fn start_sync(filter_expr: &str, format: LogFormat) -> Self {
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        Self::install(filter_expr, format, Some(serial))
    }

    /// Install capture for a single-test async binary (no `MutexGuard` held
    /// across `.await` points).
    #[allow(dead_code)]
    pub fn start_async(filter_expr: &str, format: LogFormat) -> Self {
        Self::install(filter_expr, format, None)
    }

    fn install(
        filter_expr: &str,
        format: LogFormat,
        serial: Option<MutexGuard<'static, ()>>,
    ) -> Self {
        LazyLock::force(&INSTALLED);
        let filter =
            build_logger(Some(filter_expr), "info", format, true).expect("valid test filter");
        let lines = Arc::new(Mutex::new(Vec::new()));
        *ACTIVE.write().unwrap() = Some(ActiveCapture {
            filter,
            format,
            lines: Arc::clone(&lines),
        });
        Self {
            lines,
            _serial: serial,
        }
    }

    #[allow(dead_code)]
    pub fn snapshot(&self) -> String {
        let lines = self.lines.lock().unwrap();
        if lines.is_empty() {
            String::new()
        } else {
            format!("{}\n", lines.join("\n"))
        }
    }

    #[allow(dead_code)]
    pub fn take(&self) -> String {
        let lines = std::mem::take(&mut *self.lines.lock().unwrap());
        if lines.is_empty() {
            String::new()
        } else {
            format!("{}\n", lines.join("\n"))
        }
    }
}

impl Drop for LogCapture {
    fn drop(&mut self) {
        *ACTIVE.write().unwrap() = None;
    }
}
