use crate::{
    config::Config,
    journal::{Journal, JournalError},
    model::{Embeddings, ModelError},
    pricing::{Meter, money, number},
    store::Store,
    types::*,
};
use anyhow::Result;
use serde_json::{Value, json};
use std::sync::Arc;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelKind {
    GuildText,
    Dm,
    Other,
}
#[derive(Clone)]
pub struct CommandRequest {
    pub invocation: CommandInvocation,
    pub scope: Option<Scope>,
    pub channel_kind: ChannelKind,
    pub manage_channels: bool,
    pub bot_view: bool,
    pub bot_send: bool,
    pub bot_history: bool,
    pub member_view: bool,
    pub member_history: bool,
    pub hours: Option<usize>,
}
pub const HELP: &str = "我是厄魔（やくま／Yakuma），會參考頻道前文陪你聊天的小惡魔。提及或回覆我就能聊天。\n具備管理頻道權限可用 `/install` 開啟自動回覆，或 `/uninstall` 關閉。\n白名單使用者可用 `/remember content:資料` 寫入參考資料，也可在 DM 直接貼上共用資料。\n`/catchup` 公開整理你上次發言後的懶人包（最多 12 小時），可用 hours 指定時數。\n`/usage` 私下查詢模型用量及費用估算。`/author` 查看作者網站。\n\nhttps://ai-discord-bot.gary05cx.com/";
pub fn split_memory(content: &str) -> Vec<String> {
    let chars: Vec<_> = content.trim().chars().collect();
    let mut chunks = vec![];
    let mut start = 0;
    while start < chars.len() {
        let text = chars[start..(start + 700).min(chars.len())]
            .iter()
            .collect::<String>()
            .trim()
            .to_owned();
        if !text.is_empty() {
            chunks.push(text);
        }
        if start + 700 >= chars.len() {
            break;
        }
        start += 600;
    }
    chunks
}
#[derive(Clone)]
pub struct Commands {
    pub config: Arc<Config>,
    pub store: Store,
    pub journal: Journal,
    pub embedder: Option<Arc<dyn Embeddings>>,
    pub catchup: Option<Arc<crate::catchup::Catchup>>,
}
impl Commands {
    pub async fn execute(&self, request: &CommandRequest) -> Result<CommandResult> {
        self.journal
            .append(Entry::CommandReceived {
                invocation: request.invocation.clone(),
            })
            .await?;
        let r = match request.invocation.command_name.as_str() {
            "install" | "uninstall" => self.install(request).await?,
            "remember" => self.remember(request).await?,
            "usage" => self.usage(request).await,
            "catchup" => {
                if let Some(catchup) = &self.catchup {
                    match catchup
                        .run(
                            request,
                            &self.config.catchup,
                            &self.store,
                            self.journal.sink(&request.invocation.id, true).as_ref(),
                        )
                        .await
                    {
                        Ok(result) => result,
                        Err(error) if error.is::<JournalError>() => return Err(error),
                        Err(_) => crate::catchup::result(
                            "catchup_failed",
                            "暫時無法整理懶人包，請稍後再試。",
                        ),
                    }
                } else {
                    crate::catchup::result("catchup_failed", "懶人包功能未啟用。")
                }
            }
            "help" => CommandResult::new("succeeded", "help_returned", HELP),
            "author" => CommandResult::new("succeeded", "author_returned", "https://gary05cx.com/"),
            _ => CommandResult {
                outcome: "ignored".into(),
                code: "unsupported_command".into(),
                reply: None,
                public: None,
                changed: None,
                enabled: None,
            },
        };
        self.journal
            .append(Entry::CommandResult {
                id: request.invocation.id.clone(),
                result: r.clone(),
            })
            .await?;
        Ok(r)
    }
    async fn install(&self, r: &CommandRequest) -> Result<CommandResult> {
        if r.channel_kind != ChannelKind::GuildText || !r.manage_channels {
            return Ok(CommandResult::new(
                "denied",
                if r.channel_kind == ChannelKind::GuildText {
                    "missing_manage_channels"
                } else {
                    "guild_text_required"
                },
                "請由具備管理頻道權限的成員在伺服器文字頻道執行。",
            ));
        }
        let enable = r.invocation.command_name == "install";
        if enable && !(r.bot_view && r.bot_send && r.bot_history) {
            return Ok(CommandResult::new(
                "denied",
                "missing_bot_permissions",
                "請先授予 Bot 檢視頻道、發送訊息及讀取訊息歷史的權限。",
            ));
        }
        let Some(scope) = &r.scope else {
            return Ok(CommandResult::new(
                "denied",
                "guild_text_required",
                "請由具備管理頻道權限的成員在伺服器文字頻道執行。",
            ));
        };
        let changed = self
            .store
            .installation(
                scope.clone(),
                r.invocation.command_name.clone(),
                r.invocation.id.clone(),
                r.invocation.actor_id.clone(),
                r.invocation.occurred_at,
            )
            .await;
        let (changed, enabled) = match changed {
            Ok(v) => v,
            Err(_) => {
                return Ok(CommandResult::new(
                    "failed",
                    "installation_storage_failed",
                    "暫時無法儲存頻道設定，請稍後再試。",
                ));
            }
        };
        let policy = self
            .config
            .privacy_url
            .as_ref()
            .map(|s| format!(" 隱私政策與資料申請方式：{s}"))
            .unwrap_or_default();
        let reply = if enabled {
            format!(
                "{}聊天記憶與自動回覆。頻道訊息會保存並用於聊天前文。{policy}",
                if changed {
                    "已啟用"
                } else {
                    "本頻道已啟用"
                }
            )
        } else {
            format!(
                "{}。你仍可提及或回覆 Bot 來呼叫它。",
                if changed {
                    "已關閉本頻道的自動回覆"
                } else {
                    "本頻道的自動回覆已關閉"
                }
            )
        };
        let mut result = CommandResult::new(
            if changed { "succeeded" } else { "no_change" },
            if changed {
                "settings_changed"
            } else {
                "settings_unchanged"
            },
            &reply,
        );
        result.changed = Some(changed);
        result.enabled = Some(enabled);
        Ok(result)
    }
    pub async fn remember(&self, r: &CommandRequest) -> Result<CommandResult> {
        if !self
            .config
            .allowed_memory_users
            .contains(&r.invocation.actor_id)
        {
            return Ok(CommandResult::new(
                "denied",
                "memory_user_not_allowed",
                "你沒有寫入參考資料的權限。",
            ));
        }
        if ![ChannelKind::GuildText, ChannelKind::Dm].contains(&r.channel_kind) {
            return Ok(CommandResult::new(
                "denied",
                "memory_channel_unsupported",
                "請在伺服器文字頻道或 Bot 私訊使用。",
            ));
        }
        if r.channel_kind == ChannelKind::GuildText && !r.bot_view {
            return Ok(CommandResult::new(
                "denied",
                "missing_bot_permissions",
                "請先授予 Bot 檢視頻道的權限。",
            ));
        }
        let content = r.invocation.input_text.as_deref().unwrap_or("").trim();
        if content.is_empty() || utf16_len(content) > 6000 {
            return Ok(CommandResult::new(
                "failed",
                "invalid_memory_content",
                "請提供 1 至 6000 字元的參考資料。",
            ));
        }
        let Some(emb) = &self.embedder else {
            return Ok(CommandResult::new(
                "failed",
                "embedding_disabled",
                "目前未啟用向量記憶，請聯絡維護者。",
            ));
        };
        let audit = self.journal.sink(&r.invocation.id, true);
        let texts = split_memory(content);
        audit
            .record(Audit::new(
                "memory_write",
                "started",
                json!({"chunkCount":texts.len()}),
            ))
            .await?;
        let operation = async {
            let scope = if let Some(s) = &r.scope {
                let scope = self.store.observe(s.clone()).await?;
                if scope.adult != s.adult {
                    return Ok(None);
                }
                Some(scope)
            } else {
                None
            };
            let vectors = emb.encode(&texts, &*audit).await?;
            let count = self
                .store
                .remember(
                    scope,
                    r.invocation.clone(),
                    emb.key().into(),
                    texts.iter().cloned().zip(vectors).collect(),
                )
                .await?;
            Ok::<_, anyhow::Error>(count)
        }
        .await;
        match operation {
            Ok(Some(count)) => {
                audit
                    .record(Audit::new(
                        "memory_write",
                        "received",
                        json!({"chunkCount":count,"modelKey":emb.key()}),
                    ))
                    .await?;
                Ok(CommandResult::new(
                    "succeeded",
                    "memory_stored",
                    &if r.scope.is_some() {
                        format!("已寫入 {count} 段參考資料。本頻道之後的回答可檢索這些資料。")
                    } else {
                        format!("已寫入 {count} 段共用參考資料，可供這隻 Bot 在各頻道回答時檢索。")
                    },
                ))
            }
            Ok(None) => {
                audit
                    .record(Audit::new(
                        "memory_write",
                        "failed",
                        json!({"reason":"channel_scope_changed"}),
                    ))
                    .await?;
                Ok(CommandResult::new(
                    "failed",
                    "memory_scope_changed",
                    "頻道狀態已變更，請重新執行指令。",
                ))
            }
            Err(e) if e.is::<JournalError>() => Err(e),
            Err(e) => {
                audit.record(Audit::new("memory_write","failed",json!({"reason":if e.is::<ModelError>(){"embedding_failed"}else{"storage_failed"}}))).await?;
                Ok(CommandResult::new(
                    "failed",
                    "memory_write_failed",
                    "參考資料寫入失敗，請稍後再試。",
                ))
            }
        }
    }
    async fn usage(&self, r: &CommandRequest) -> CommandResult {
        if r.invocation.guild_id.is_none() {
            return CommandResult::new("denied", "guild_required", "請在伺服器內執行 `/usage`。");
        }
        let records = match self.store.records("audit").await {
            Ok(v) => v,
            Err(_) => {
                return CommandResult::new(
                    "failed",
                    "usage_unavailable",
                    "暫時無法查詢模型用量，請稍後再試。",
                );
            }
        };
        let mut lines = vec![];
        for route in &self.config.routes {
            let mut received = 0;
            let mut measured = 0;
            let (mut input, mut cached, mut output) = (0, 0, 0);
            let mut cost = 0.0;
            let mut priced = 0;
            let mut reasoning = 0;
            let mut reasoning_known = true;
            let mut priority = 0;
            let mut regional = 0;
            for record in &records {
                let e = &record["event"];
                if e["routeId"] != route.id
                    || e["outcome"] != "received"
                    || !e["requestedModel"]
                        .as_str()
                        .is_some_and(|m| m.eq_ignore_ascii_case(&route.model))
                    || ![
                        "decide",
                        "filter_input",
                        "filter_output",
                        "draft",
                        "search_gate",
                        "answer",
                    ]
                    .contains(&e["stage"].as_str().unwrap_or(""))
                {
                    continue;
                }
                received += 1;
                let usage = &e["data"]["usage"];
                if let (Some(i), Some(o)) = (
                    usage["input_tokens"]
                        .as_u64()
                        .or_else(|| usage["prompt_tokens"].as_u64()),
                    usage["output_tokens"]
                        .as_u64()
                        .or_else(|| usage["completion_tokens"].as_u64()),
                ) {
                    let c = usage["input_tokens_details"]["cached_tokens"]
                        .as_u64()
                        .or_else(|| usage["prompt_tokens_details"]["cached_tokens"].as_u64())
                        .unwrap_or(0);
                    if c <= i {
                        input += i;
                        output += o;
                        cached += c;
                        measured += 1;
                    }
                }
                if let Some(meter) =
                    Meter::from_response(&e["data"], e["endpoint"].as_str().unwrap_or(""))
                {
                    cost += meter.estimate_usd();
                    priced += 1;
                    if let Some(r) = meter.reasoning {
                        reasoning += r;
                    } else {
                        reasoning_known = false;
                    }
                    if meter.priority {
                        priority += 1;
                    }
                    if meter.us_region {
                        regional += 1;
                    }
                }
            }
            if received == 0 {
                continue;
            }
            let price = if priced == received {
                format!(
                    "，累積費用估算：US${}（grok-4.7 公開 API 費率{}）",
                    money(cost),
                    if route.model == "grok-4.7" {
                        ""
                    } else {
                        "；模型不符，僅為假設估算，不代表實際費用"
                    }
                )
            } else {
                "，無法估算費用（缺少可驗證的逐次用量或端點資料）".into()
            };
            let tokens = if measured == 0 {
                "用量未知".to_owned()
            } else {
                let prefix = if measured < received { "已知" } else { "" };
                format!(
                    "{prefix}輸入 {}（快取 {}）／輸出 {} tokens",
                    number(input),
                    number(cached),
                    number(output)
                )
            };
            let reasoning = if priced == received && reasoning_known {
                format!("（其中推理 {}）", number(reasoning))
            } else if measured > 0 {
                "（推理用量未知）".to_owned()
            } else {
                String::new()
            };
            lines.push(format!(
                "{}：{tokens}{reasoning}{price}；確認的 priority {} 次、US 區域 {} 次",
                route.id, priority, regional
            ));
        }
        if lines.is_empty() {
            CommandResult::new("no_data", "no_usage", "目前沒有可估算的用量。")
        } else {
            CommandResult::new("succeeded", "usage_returned", &lines.join("\n"))
        }
    }
    pub async fn reply_status(&self, id: String, status: &str) -> Result<()> {
        self.journal
            .append(Entry::CommandReply {
                id,
                status: status.into(),
            })
            .await
    }
}

/// Raw registration JSON is also used by the offline dry-run and fixture tests.
pub fn registration(global: bool) -> Vec<Value> {
    registration_with_catchup(global, &crate::config::CatchupLimits::default())
}
pub fn registration_with_catchup(
    global: bool,
    catchup: &crate::config::CatchupLimits,
) -> Vec<Value> {
    let mut commands = vec![
        json!({"name":"install","description":"開啟本頻道的聊天記憶與自動回覆","default_member_permissions":"16","contexts":[0]}),
        json!({"name":"uninstall","description":"關閉本頻道的自動回覆，改用提及或回覆 Bot","default_member_permissions":"16","contexts":[0]}),
        json!({"name":"remember","description":"白名單使用者寫入參考資料，支援私訊","default_member_permissions":null,"contexts":[0,1],"options":[{"type":3,"name":"content","description":"要保存的參考資料，最多 6000 字元","required":true,"min_length":1,"max_length":6000}]}),
        json!({"name":"help","description":"查看 Bot 簡介與使用方式","contexts":[0]}),
        json!({"name":"author","description":"查看作者網站","contexts":[0]}),
        json!({"name":"usage","description":"查詢 Yakuma 累積的美元費用估算","default_member_permissions":null,"contexts":[0]}),
    ];
    if catchup.enabled {
        let description = format!(
            "整理你上次發言後頻道的懶人包（最多 {} 小時）",
            catchup.max_hours
        );
        commands.push(json!({"name":"catchup","description":description,"name_localizations":{"zh-TW":"懶人包"},"description_localizations":{"zh-TW":description},"contexts":[0],"options":[{"type":4,"name":"hours","description":"指定最近幾小時，忽略上次發言時間","required":false,"min_value":1,"max_value":catchup.max_hours}]}));
    }
    for c in &mut commands {
        if global {
            c["integration_types"] = json!([0]);
        } else if let Some(o) = c.as_object_mut() {
            o.remove("contexts");
        }
    }
    commands
}
