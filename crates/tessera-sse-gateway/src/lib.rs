//! Dedicated SSE gateway serving `GET /v1/events` and
//! `GET /v1/outlets/{outlet_id}/events` with zero Redis dependency.

pub mod config;
pub mod run;
pub mod server;

pub use config::{DEFAULT_SSE_PORT, SseGatewayArgs, SseGatewayConfig};
pub use run::run;
pub use server::{SseGatewayDeps, build_router};
