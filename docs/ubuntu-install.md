# Ubuntu 安裝與執行

這份文件說明如何在 Ubuntu 上自行編譯並執行 DiscordYakuma。它**不會**替你部署、SSH 上機，或啟動任何服務；你確認設定無誤後，才自己執行或 enable systemd unit。

請只跑**一個** Yakuma 行程。資料目錄預設是專案下的 `.yakuma/`，必須與其他 bot 隔離。不要把現有 bot 的 token、資料庫或 spool 複製過來，也不要把 `DATABASE_URL`、`DUCKDB_PATH`、`SPOOL_DIR` 指到另一隻 bot 的路徑。

頭像與橫幅不會在啟動時自動套用。請把 `assets/branding/icon.png` 與 `assets/branding/banner.png`（可選更高解析度的 `banner-1360x480.png`）上傳到 [Discord Developer Portal](https://discord.com/developers/applications) 對應的應用程式。

## 你需要自行填入的設定

從範本複製後，只填入你自己的密鑰與 ID，不要把真實值提交到 git：

```bash
cp .env.example .env
cp config.example.json config.json
```

必填：

- `DISCORD_TOKEN`：Discord bot token
- `DISCORD_APPLICATION_ID`：Discord 應用程式 ID（建議填；註冊斜線指令時若已設定，會與 token 對應的應用程式核對）
- `XAI_API_KEY` 或 `LLM_API_KEY`：xAI API key，供 Grok 對話使用

選填：

- `DISCORD_TEST_GUILD_ID`：只在測試伺服器註冊斜線指令時需要
- `config.json` 的 `rememberAllowedUserIds`：允許用 `/remember` 或 1:1 私訊匯入共用資料的 Discord 使用者 ID
- `SEARXNG_URL`：啟用公開搜尋；留空則關閉
- `PEER_BOT_IDS`：受信任的其他 bot 使用者 ID（逗號分隔，不要包含本 bot）
- 資料庫：預設使用 `.yakuma/yakuma.duckdb`。只有要改用 PostgreSQL 時才設定 `DATABASE_DRIVER=postgres` 與 `DATABASE_URL`
- `DUCKDB_PATH`、`SPOOL_DIR`：若要改預設路徑，仍必須指向**只屬於 Yakuma** 的目錄

完整變數說明見 [`configuration.md`](configuration.md) 與 `.env.example`。

## 系統套件

需要 Rust **1.88 或更新**（本倉 `rust-version` 為 1.88）、編譯工具、OpenSSL 開發檔與 `pkg-config`。bundled DuckDB 會在編譯時一併建構，通常還需要可用的 C++ 工具鏈。OCR 為選用（需本機 Tesseract）。PostgreSQL 亦為選用。

以 Ubuntu 22.04 或 24.04 為例：

```bash
sudo apt-get update
sudo apt-get install -y build-essential pkg-config libssl-dev ca-certificates git curl
```

選用：

```bash
# OCR（/usage 與聊天以外的圖片文字辨識；未安裝時可把 OCR_ENABLED=false）
sudo apt-get install -y tesseract-ocr tesseract-ocr-chi-tra tesseract-ocr-eng

# 只有在使用 PostgreSQL 而不是預設 DuckDB 時才需要
sudo apt-get install -y libpq-dev
```

若 `cargo build` 或執行時出現 `GLIBCXX_` / `libstdc++` 相關錯誤，請安裝較新的 `libstdc++6`（例如 Ubuntu 22.04 可啟用 backport 或使用系統已提供的 gcc-14 執行階段），再確認 `ldd target/release/discord-yakuma` 能找到相容的 `libstdc++.so.6`。不要把其他 bot 的函式庫路徑混進來。

## 安裝 Rust

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
# 依 rustup 提示載入環境，或重新開啟 shell
rustup toolchain install 1.88.0
rustc --version   # 應為 1.88.0 或更新
```

## 取得原始碼並編譯

```bash
git clone https://github.com/Gary05CX/DiscordYakuma.git
cd DiscordYakuma
git checkout feat/rust-grok-parity

# 填好上一節的 .env 與 config.json 後：
set -a && source .env && set +a
cargo build --release
```

發行檔在 `target/release/discord-yakuma`。

## 檢查設定、遷移與（可選）註冊指令

下列指令都由你在本機執行。`config-check` 與 `migrate` 不需要連到 Discord；`commands --dry-run` 也不會寫入 Discord。不要在未檢查前就啟動 `run`。

```bash
set -a && source .env && set +a
./target/release/discord-yakuma config-check
./target/release/discord-yakuma migrate
./target/release/discord-yakuma commands --scope guild --dry-run
```

確認輸出無誤後，才實際註冊斜線指令（會呼叫 Discord API）：

```bash
# 測試伺服器（需要 DISCORD_TEST_GUILD_ID）：
./target/release/discord-yakuma commands --scope guild
# 或全域註冊：
# ./target/release/discord-yakuma commands --scope global
```

然後自行啟動（本文件不會幫你啟動）：

```bash
./target/release/discord-yakuma run
```

離線指令摘要：

- `config-check`：驗證設定，不連線
- `migrate`：初始化或檢查 Yakuma 專用資料庫
- `commands --scope guild|global [--dry-run]`：註冊斜線指令
- `replay-journal`：重放本機 journal spool
- `run`：連接 Discord（需你明確執行）

## systemd 單元範例

下面是供你自行安裝與 enable 的範例。**不要**在未檢查設定前執行 `systemctl start` 或 `enable`；這份文件也不會替你安裝服務。

把路徑、使用者改成你的實際值。`WorkingDirectory` 建議就是 clone 下來的專案目錄，讓預設的 `.yakuma/` 落在該處。`EnvironmentFile` 指向你的 `.env`，該檔權限應僅限服務使用者可讀。

```ini
[Unit]
Description=DiscordYakuma
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=yakuma
Group=yakuma
WorkingDirectory=/home/yakuma/DiscordYakuma
EnvironmentFile=/home/yakuma/DiscordYakuma/.env
ExecStart=/home/yakuma/DiscordYakuma/target/release/discord-yakuma run
Restart=on-failure
RestartSec=5
# 單一行程：不要同時開第二個相同 WorkingDirectory / 資料庫的 Yakuma。

[Install]
WantedBy=multi-user.target
```

你確認無誤後，可以自行：

```bash
sudo cp yakuma.service /etc/systemd/system/yakuma.service
sudo systemctl daemon-reload
# 只有在你準備好啟動時才執行：
# sudo systemctl enable --now yakuma.service
```

## 安全提醒

- 每個 Yakuma 實例使用自己的 `.yakuma` 資料目錄與 spool
- 單一行程；不要讓兩個行程共用同一個 DuckDB 檔。若使用 PostgreSQL，行程會以 `LOCK TABLE EXCLUSIVE` 保護，仍應只跑一個行程
- 日誌不應傾印 HTTP 或 SQL 內容
- 本專案不會幫你部署，也不會在遠端主機啟動 bot
