//! SurrealDB-backed bi-temporal graph memory backend and MCP tool schemas.

pub mod schema;
pub mod surreal;
pub mod types;

use std::future::Future;
use std::pin::Pin;

use crate::InternalCaller;

pub use surreal::{SurrealConfig, SurrealMemoryBackend};
pub use types::{
    DEFAULT_SHORT_TERM_TTL_SECONDS, EntityInput, EntityRecord, EntitySlug, FactRecord,
    ForgetRequest, ForgetResult, MAX_SHORT_TERM_TTL_SECONDS, MIN_SHORT_TERM_TTL_SECONDS,
    MemoryError, MemoryPlacement, MemoryScope, MemoryTier, RecallRequest, RecallResult,
    RecallScope, RecallTier, StoreRequest, StoreResult, memory_tool_schemas,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait MemoryBackend: Send + Sync {
    fn store<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: StoreRequest,
    ) -> BoxFuture<'a, Result<StoreResult, MemoryError>>;

    fn recall<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: RecallRequest,
    ) -> BoxFuture<'a, Result<RecallResult, MemoryError>>;

    fn forget<'a>(
        &'a self,
        caller: &'a InternalCaller,
        req: ForgetRequest,
    ) -> BoxFuture<'a, Result<ForgetResult, MemoryError>>;
}
