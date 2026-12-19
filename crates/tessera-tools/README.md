# `tessera-tools`

This crate implements the built-in `web_search` and `web_fetch` tools. The [worker executor](../tessera-worker/src/drain/responder/tools.rs) connects them to the [shared tool contracts](../tessera-core/src/tools.rs). [Generation policies](../tessera-generation/README.md) decide whether a tool batch can run.

## Search

Start in [search](./src/search.rs) for `bind_search`, provider selection, result fusion and content budgets. `execute_search` runs the selected providers. Change provider-specific request and response formats in [search providers](./src/search_providers.rs), not in the agent loop.

## Fetch

Start in [fetch](./src/fetch.rs) for `bind_fetch`, `GuardedFetch` and `execute_fetch_call`. [Content handling](./src/fetch_content.rs) classifies media types, decodes bytes and extracts text or Markdown from HTML. [Retry policy](./src/fetch_retry.rs) classifies failures and computes delays.

[Shrinking](./src/shrink.rs) marks truncated results. For model-assisted summaries, see [generation summarization](../tessera-generation/src/summarize.rs). For remote tool calls, see [tessera-mcp](../tessera-mcp/README.md).

Run `cargo test -p tessera --test generation_search --test generation_fetch --test fetch_content`.
