//! Redis-backed integration tests. Run with `--features it-redis` and `TEST_REDIS_URL` (db 25..=31).

#![cfg(feature = "it-redis")]

#[path = "../it_support/mod.rs"]
mod it_support;
#[path = "../support/mod.rs"]
mod support;

mod catalog;
mod first_batch;
mod registry;
mod steering;
mod tasks;
mod usage;
