//! Built-in agent tools: `web_search` provider ladder, guarded `web_fetch`,
//! HTML/content extraction, retry classification, and oversized-output shrinking.

pub mod fetch;
pub mod fetch_content;
pub mod fetch_retry;
pub mod search;
pub mod search_providers;
pub mod shrink;

pub use fetch::FetchConfig;
pub use search::SearchConfig;
