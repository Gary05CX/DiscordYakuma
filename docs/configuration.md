# DiscordYakuma configuration

All persistent paths and environment names are Yakuma-specific. Do not reuse another bot's `DATABASE_URL`, DuckDB file, or spool directory.

## Environment

See `.env.example`. `DISCORD_TOKEN` is required to load a runtime config. Generation uses official xAI endpoints only:

- `https://api.x.ai/v1` (default)
- `https://us.api.x.ai/v1` (US regional; token rates are billed at 1.1× according to the official pricing page checked 2026-11-17)

Default chat model is `grok-4.7`. You may set `LLM_MODEL` to another documented xAI model ID, but `/usage` still prices with the **grok-4.7** public API profile unless the implementation is later updated with a newly verified official table. Estimates for a different model are labeled as hypothetical and are not a bill.

`XAI_API_KEY` or `LLM_API_KEY` is required for generation routes. Route-level `apiKeyEnv` may name a different environment variable; preset secrets are not forwarded into a custom URL.

Optional embeddings (`EMBEDDING_*`) are an independent retrieval tool, never an alternative chat backend. Optional `SEARXNG_URL` enables the same gated public-search flow as the reference bot. `OCR_ENABLED` defaults to `true`.

Peer bots, remember allowlists, failover cooldowns, and conversation limits follow the same ranges as DiscordBigFatFish. Remember allowlist IDs live in `config.json` (`rememberAllowedUserIds`); an absent default config file is treated as an empty allowlist.

## File config

`config.example.json` shows the allowed JSON shape. Unknown fields, duplicate route IDs, and out-of-range values are rejected. At most five generation routes are accepted, and each route's `provider` must be `xai` when set.

## Data

Default store: `.yakuma/yakuma.duckdb`. Default journal spool: `.yakuma/inbox`. PostgreSQL is used only when `DATABASE_DRIVER=postgres` or `DATABASE_URL` is set. There is no automatic migration from another bot or driver.

## Pricing profile (verified 2026-11-17, HKT)

Official sources:

- https://docs.x.ai/developers/pricing
- https://docs.x.ai/developers/advanced-api-usage/prompt-caching/usage-and-pricing

Selected profile: `grok-4.7` public API. No official `grok-4.8` price list was found (the model page returned 404). Cursor/Grok Build “Fast” rates and Batch discounts are not applied to this real-time bot.

Responses API usage fields used: `input_tokens`, `input_tokens_details.cached_tokens`, `output_tokens`, `output_tokens_details.reasoning_tokens`. Cached tokens are a subset of input. Reasoning tokens are billed at the output rate and are already included in `output_tokens`. Long-context rates apply to the whole request once total input (including cached tokens) reaches 200,000. Priority 2× applies only when the response confirms `"service_tier": "priority"`. Missing usage or an unverified endpoint is shown as 無法估算, never as US$0.
