pub mod log_capture;
pub mod mock_langfuse;
pub mod mock_openai;
pub mod outlet_receiver;

/// Enables `env_logger` with its test writer when `RUST_LOG` is set.
#[allow(dead_code)]
pub fn init_test_logging() {
    let _ = tessera_observability::init_test_logging();
}
