use std::sync::{Arc, LazyLock, Mutex, RwLock};

use tessera::observability::{
    EnvLogger, LogFormat, build_logger, format_record_json, format_record_text,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

struct ActiveCapture {
    filter: EnvLogger,
    format: LogFormat,
    lines: Arc<Mutex<Vec<String>>>,
}

static ACTIVE: LazyLock<RwLock<Option<ActiveCapture>>> = LazyLock::new(|| RwLock::new(None));
static SERIAL: LazyLock<Arc<AsyncMutex<()>>> = LazyLock::new(|| Arc::new(AsyncMutex::new(())));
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
    _serial: OwnedMutexGuard<()>,
}

impl LogCapture {
    /// Install capture for synchronous tests, serializing against both sync
    /// and async log-capture tests in the same binary.
    #[allow(dead_code)]
    pub fn start_sync(filter_expr: &str, format: LogFormat) -> Self {
        let serial = Arc::clone(&SERIAL).blocking_lock_owned();
        Self::install(filter_expr, format, serial)
    }

    /// Install capture for async tests, serializing across `.await` points
    /// so concurrent tests in the same binary never overwrite each other.
    #[allow(dead_code)]
    pub async fn start_async(filter_expr: &str, format: LogFormat) -> Self {
        let serial = Arc::clone(&SERIAL).lock_owned().await;
        Self::install(filter_expr, format, serial)
    }

    fn install(filter_expr: &str, format: LogFormat, serial: OwnedMutexGuard<()>) -> Self {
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
