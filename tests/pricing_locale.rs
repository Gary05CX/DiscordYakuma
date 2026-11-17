use discord_yakuma::{
    presentation::{language_prompt, public_reply, without_bot_mention},
    pricing::{Meter, money, number},
    types::{BUSY, cut_utf16, utf16_len},
};
use serde_json::json;
fn meter(input: u64, cached: u64, output: u64, reasoning: u64) -> Meter {
    Meter::from_response(&json!({"usage":{"input_tokens":input,"input_tokens_details":{"cached_tokens":cached},"output_tokens":output,"output_tokens_details":{"reasoning_tokens":reasoning}}}),"https://api.x.ai/v1").unwrap()
}
fn near(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-10, "{a} != {b}");
}
#[test]
fn grok47_threshold_is_per_request_all_tokens_and_includes_cache() {
    near(
        meter(199999, 99999, 1000, 600).estimate_usd(),
        (100000.0 * 2.0 + 99999.0 * 0.5 + 1000.0 * 6.0) / 1e6,
    );
    near(
        meter(200000, 100000, 1000, 600).estimate_usd(),
        (100000.0 * 4.0 + 100000.0 * 1.0 + 1000.0 * 12.0) / 1e6,
    );
    near(meter(200001, 200001, 0, 0).estimate_usd(), 0.200001);
    let a = meter(100000, 0, 0, 0).estimate_usd();
    near(a + a, 0.4);
    assert_ne!(
        a + a,
        meter(200000, 0, 0, 0).estimate_usd(),
        "do not aggregate input before selecting request tier"
    );
}
#[test]
fn reasoning_is_output_subset_not_double_counted_and_cache_not_extra_input() {
    near(
        meter(1000000, 250000, 100000, 90000).estimate_usd(),
        (750000.0 * 4.0 + 250000.0 + 100000.0 * 12.0) / 1e6,
    );
    near(
        meter(100, 20, 50, 0).estimate_usd(),
        meter(100, 20, 50, 50).estimate_usd(),
    );
    assert!(Meter::from_response(&json!({"usage":{"input_tokens":10,"input_tokens_details":{"cached_tokens":11},"output_tokens":1}}),"https://api.x.ai/v1").is_none());
    assert!(Meter::from_response(&json!({"usage":{"input_tokens":10,"output_tokens":1,"output_tokens_details":{"reasoning_tokens":2}}}),"https://api.x.ai/v1").is_none());
    assert!(
        Meter::from_response(&json!({"usage":{"input_tokens":10}}), "https://api.x.ai/v1")
            .is_none()
    );
}
#[test]
fn only_confirmed_priority_and_official_us_endpoint_adjust_estimates() {
    let base = json!({"usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":20},"output_tokens":50,"output_tokens_details":{"reasoning_tokens":30}},"service_tier":"default"});
    let a = Meter::from_response(&base, "https://api.x.ai/v1")
        .unwrap()
        .estimate_usd();
    let mut priority = base.clone();
    priority["service_tier"] = json!("priority");
    near(
        Meter::from_response(&priority, "https://api.x.ai/v1")
            .unwrap()
            .estimate_usd(),
        a * 2.0,
    );
    near(
        Meter::from_response(&priority, "https://us.api.x.ai/v1/")
            .unwrap()
            .estimate_usd(),
        a * 2.2,
    );
    for tier in ["auto", "batch", "fast", "unknown"] {
        priority["service_tier"] = json!(tier);
        near(
            Meter::from_response(&priority, "https://api.x.ai/v1")
                .unwrap()
                .estimate_usd(),
            a,
        );
    }
    assert!(Meter::from_response(&base, "https://other.test/v1").is_none());
}
#[test]
fn taiwan_baseline_matches_reference_language_detection_and_ux() {
    assert!(language_prompt("這個功能要怎麼用？").contains("臺灣"));
    assert!(language_prompt("你知唔知點解？").contains("香港粵語"));
    assert!(language_prompt("> 唔該\n這是什麼意思？").contains("臺灣"));
    assert!(language_prompt("`唔該` 這是什麼？ https://example.test/唔").contains("臺灣"));
    assert!(language_prompt("How does this work?").contains("使用的語言"));
    assert!(language_prompt("これは何ですか？").contains("使用的語言"));
    assert_eq!(number(1234567), "1,234,567");
    assert_eq!(money(1234.5), "1,234.50");
    assert_eq!(money(0.0000001234), "0.0000001234");
    assert_eq!(money(0.0), "0.00");
    assert_eq!(without_bot_mention("<@123> 內容 <@!123>", "123"), "內容");
    let prompt = include_str!("../prompts/system.md");
    assert!(prompt.contains("臺灣讀者") && prompt.contains("毒舌") && prompt.contains("愛玩梗"));
    assert!(!prompt.contains("你是 Kai"));
    assert_eq!(BUSY, "目前訊息太多，請稍後再試。");
    assert!(!BUSY.contains("而家"));
}
#[test]
fn public_reply_strips_reasoning_citations_and_sources_but_preserves_code() {
    assert_eq!(
        public_reply("Reference counting keeps track of ownership.").as_deref(),
        Some("Reference counting keeps track of ownership.")
    );
    assert_eq!(
        public_reply("來源很多，需要逐一比對。").as_deref(),
        Some("來源很多，需要逐一比對。")
    );
    assert_eq!(
        public_reply("答案是四。[1]\n\n來源： https://example.com").as_deref(),
        Some("答案是四。")
    );
    assert_eq!(
        public_reply("&lt;think&gt;internal&lt;/think&gt;正文 [官方網站](https://example.com)")
            .as_deref(),
        Some("正文 官方網站")
    );
    assert_eq!(
        public_reply("陣列是 `[1]`。[2]\n來源：`secret`").as_deref(),
        Some("陣列是 `[1]`。")
    );
    assert_eq!(
        public_reply("```analysis\n第一行\n第二行\n```\n正文").as_deref(),
        Some("正文")
    );
    assert!(public_reply("```analysis\n未封閉\n多行").is_none());
    assert!(public_reply("<analysis>unclosed").is_none());
    assert!(public_reply(&format!("`````go\n有事就說吧。{}", "}````".repeat(90))).is_none());
    let long = public_reply(&"😀".repeat(1200)).unwrap();
    assert!(utf16_len(&long) <= 2000);
    assert!(long.ends_with('…'));
    assert_eq!(cut_utf16("😀😀", 3), "😀");
}
