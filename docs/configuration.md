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

## Public catch-up (`/catchup`, 懶人包)

Enabled by default, including when `catchup` is absent. Guild text channels only; both caller and bot need View Channel and Read Message History. Replies are **always public**, with mentions disabled. Optional `hours` ignores the caller's last-message anchor. The window is floored by the channel's current history boundary and capped at the interaction time.

| `catchup` field | Default | Range |
|---|---|---|
| `enabled` | `true` | boolean |
| `maxHours` | `12` | 1–24 |
| `minMessages` | `5` | 1–50; below this, list up to five without summarization |
| `maxMessages` | `600` | 50–2000; keep newest |
| `pageCap` | `10` | 1–30 pages of 100; 45-second fetch deadline |
| `singlePassChars` | `20000` | 4000–60000; otherwise map/reduce in 16000-character chunks |
| `maxChunks` | `4` | 1–8; keep newest |
| `maxReplyChars` | `1900` | 500–1990 UTF-16 units |
| `includePeerBots` | `true` | boolean; own bot is always included |
| `persistFetched` | `true` | boolean; eligible fetched messages use existing epoch-scoped storage |
| `cooldownSeconds` | `120` | 0–3600 per user |
| `maxConcurrent` | `2` | 1–8 bot-wide; one run per channel |
| `maxRunsPerChannelPerHour` | `12` | 1–120 |
| `timezone` | `Asia/Hong_Kong` | IANA timezone from system `/usr/share/zoneinfo` (install `tzdata`) |

Human messages, this bot and configured peers are eligible for backfill, even when peer lines are excluded from the summary. Webhooks, system messages and Thinking placeholders are never saved. Catch-up model calls and adult-channel reviews audit only model/usage/count metadata, not transcripts or summaries. Command results omit the public text. Adult channels use the existing input/output safety filters. Summary tone lightly follows the loaded general/adult persona, while facts stay neutral. No cross-channel memory or search is used.

Command registration respects `catchup.enabled` and `maxHours` in the file config; registration remains an explicit operator action, not a runtime side effect.

## Data

Default store: `.yakuma/yakuma.duckdb`. Default journal spool: `.yakuma/inbox`. PostgreSQL is used only when `DATABASE_DRIVER=postgres` or `DATABASE_URL` is set. There is no automatic migration from another bot or driver.

## Pricing profile (verified 2026-11-17, HKT)

Official sources:

- https://docs.x.ai/developers/pricing
- https://docs.x.ai/developers/advanced-api-usage/prompt-caching/usage-and-pricing

Selected profile: `grok-4.7` public API. No official `grok-4.8` price list was found (the model page returned 404). Cursor/Grok Build “Fast” rates and Batch discounts are not applied to this real-time bot.

Responses API usage fields used: `input_tokens`, `input_tokens_details.cached_tokens`, `output_tokens`, `output_tokens_details.reasoning_tokens`. Cached tokens are a subset of input. Reasoning tokens are billed at the output rate and are already included in `output_tokens`. Long-context rates apply to the whole request once total input (including cached tokens) reaches 200,000. Priority 2× applies only when the response confirms `"service_tier": "priority"`. Missing usage or an unverified endpoint is shown as 無法估算, never as US$0.
