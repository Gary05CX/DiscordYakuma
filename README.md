# DiscordYakuma

厄魔（やくま／Yakuma）是以 [DiscordBigFatFish](https://github.com/Gary05CX/DiscordBigFatFish) 為功能與命令對照的 Rust／xAI Discord bot。

這不是官方 Grok 吉祥物。性格是張揚、毒舌、愛玩梗、尺度較寬、偏小惡魔、說話比較衝；不會把每一句都變成罵人，也不承諾「無限制」內容或繞過模型安全規則。面向臺灣讀者的用語、繁體用字與細節 UX 沿用大肥魚原始碼，不會改成粵語客服口吻；只有使用者這一輪明確使用其他語言或香港粵語時，才依原作規則配合。

本專案由 Grok Bot 協助完成，執行時使用 [xAI](https://x.ai) Grok。它不是 xAI、Grok 或 Discord 的官方產品。

## 形象

請把下列檔案上傳到 Discord 應用程式，而不是直接啟動後自動覆蓋：

- 頭像：[`assets/branding/icon.png`](assets/branding/icon.png)（1024×1024）
- 橫幅：[`assets/branding/banner.png`](assets/branding/banner.png)（680×240）
- 更高解析度橫幅來源：[`assets/branding/banner-1360x480.png`](assets/branding/banner-1360x480.png)（相同構圖與裁切）

橫幅裁切會稍微碰到角尖，請勿說成未裁切。出處與授權說明見 [`assets/branding/PROVENANCE.md`](assets/branding/PROVENANCE.md)。

## 命令（與大肥魚相同）

- `/install`、`/uninstall`：在伺服器文字頻道開關自動回覆（需要管理頻道權限）
- `/remember content:`：白名單使用者寫入參考資料；授權過的私訊匯入會成為這隻 bot 跨伺服器的共用知識，未授權則不會留下紀錄或回覆
- `/help`、`/author`、`/usage`

一般聊天同樣用提及或回覆呼叫。已安裝的頻道可自動決定是否插話。同一頻道的對話歷史依大肥魚規則共享（頻道＋年齡分界），不是每人一份獨立聊天紀錄。

## 並行上限

全域最多同時處理 **8** 個進行中的對話任務，不是只保留 8 份歷史。同一共享歷史必須依序處理；第 9 個請求若超過有界佇列會收到忙碌提示「目前訊息太多，請稍後再試。」。錯誤、逾時或取消後會釋放名額。

## 費用估算

`/usage` 會列出輸入（含快取子集）、輸出、以及可取得的推理 token。預設會計資料採用 **Grok 4.7 公開 API 費率**，來源是 [xAI Pricing](https://docs.x.ai/developers/pricing) 與 [Usage & Pricing](https://docs.x.ai/developers/advanced-api-usage/prompt-caching/usage-and-pricing)，於 2026-11-17 核對：

- 提示少於 200,000 tokens：每百萬 tokens 輸入 US$2.00、快取輸入 US$0.50、輸出 US$6.00
- 單次請求提示（含快取）達到 200,000 tokens 後，該次全部 token 改為 US$4.00 / US$1.00 / US$12.00
- 推理 token 已包含在輸出量，不會再加一次
- 僅在回應確認 `service_tier` 為 `priority` 時套用 2 倍；美國區域端點 `https://us.api.x.ai/v1` 再乘 1.1
- 查無官方 **grok-4.8** 價目（模型頁 404）。執行模型與費率設定分開；若模型不是 grok-4.7，估算會標成假設估算，不代表實際帳單。缺少用量或可核實端點時顯示「無法估算」，不會當成 US$0。

這些數字是 bot 內部估算，不是 xAI 帳單本身。

## 安裝與執行

需要 Rust 1.88+（本倉 `rust-version`）。預設資料寫入 `.yakuma/`，請勿指向其他 bot 的資料庫或憑證。Ubuntu 逐步安裝、發行版編譯與 systemd 範例見 [`docs/ubuntu-install.md`](docs/ubuntu-install.md)。那份文件同樣不會替你部署或啟動 bot。

你還需要自行填入（不要把真實值提交到 git）：

- 必填：`DISCORD_TOKEN`、`DISCORD_APPLICATION_ID`、`XAI_API_KEY`（或 `LLM_API_KEY`）
- 選填：`DISCORD_TEST_GUILD_ID`、`config.json` 的 `rememberAllowedUserIds`、`SEARXNG_URL`、`PEER_BOT_IDS`，以及不使用預設 DuckDB 時的 `DATABASE_URL` / `DUCKDB_PATH`

```bash
cp .env.example .env
cp config.example.json config.json
# 編輯 .env，填入你自己的 DISCORD_TOKEN、DISCORD_APPLICATION_ID 與 XAI_API_KEY
# 可選：在 config.json 設定 rememberAllowedUserIds
set -a && source .env && set +a
cargo run -- config-check
cargo run -- migrate
cargo run -- commands --scope guild --dry-run
# 確認無誤後才實際註冊：
# cargo run -- commands --scope guild
# cargo run -- run
```

離線指令：

- `config-check`：驗證設定，不連線
- `commands --scope guild|global [--dry-run]`：註冊斜線指令
- `migrate`：初始化或檢查 Yakuma 專用資料庫
- `replay-journal`：重放本機 journal spool
- `run`：連接 Discord（需明確執行，測試不會自動啟動）

`/catchup`（懶人包）預設啟用，在伺服器文字頻道公開整理你上次發言後最多 12 小時的訊息；可用 `hours` 指定時數。需要檢視頻道及讀取歷史權限。預設會透過現有儲存路徑補存合資格訊息，摘要及逐字稿不寫入模型稽核或指令結果。

更完整的環境變數與設定欄位說明見 [`docs/configuration.md`](docs/configuration.md)。Ubuntu 安裝步驟見 [`docs/ubuntu-install.md`](docs/ubuntu-install.md)。功能對照與缺口見 [`docs/PARITY.md`](docs/PARITY.md)。

## 測試

不會對 Discord 或 xAI 發出真實計費請求：

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## 安全注意

- 不要把現有 bot 的 token、資料庫或 spool 目錄複製到這裡
- 日誌與失敗訊息避免傾印 HTTP／SQL 內容
- 本專案不會幫你部署或在遠端主機啟動 bot


## License

Copyright (C) 2026 Gary05CX

This program is free software under the GNU General Public License v3.0 (SPDX: GPL-3.0-only). See [LICENSE](LICENSE) for the full terms.
