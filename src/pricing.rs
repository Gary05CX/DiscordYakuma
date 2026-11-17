//! Public Grok4.7 pricing profile, verified 2026-11-17. Not a billing API.
use serde_json::Value;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meter {
    pub input: u64,
    pub cached: u64,
    pub output: u64,
    pub reasoning: Option<u64>,
    pub priority: bool,
    pub us_region: bool,
}
impl Meter {
    pub fn from_response(raw: &Value, endpoint: &str) -> Option<Self> {
        let u = &raw["usage"];
        let input = u["input_tokens"].as_u64()?;
        let cached = u["input_tokens_details"]["cached_tokens"]
            .as_u64()
            .unwrap_or(0);
        let output = u["output_tokens"].as_u64()?;
        let reasoning = u["output_tokens_details"]["reasoning_tokens"].as_u64();
        if cached > input || reasoning.is_some_and(|r| r > output) {
            return None;
        }
        if !["https://api.x.ai/v1", "https://us.api.x.ai/v1"]
            .contains(&endpoint.trim_end_matches('/'))
        {
            return None;
        }
        Some(Self {
            input,
            cached,
            output,
            reasoning,
            priority: raw["service_tier"] == "priority",
            us_region: endpoint.trim_end_matches('/') == "https://us.api.x.ai/v1",
        })
    }
    pub fn estimate_usd(&self) -> f64 {
        // Threshold applies per request, to cached+uncached input, and doubles ALL rates.
        let long = if self.input >= 200_000 { 2.0 } else { 1.0 };
        let tier = if self.priority { 2.0 } else { 1.0 };
        let region = if self.us_region { 1.1 } else { 1.0 };
        // output_tokens already includes reasoning: never add reasoning_tokens again.
        ((self.input - self.cached) as f64 * 2.0
            + self.cached as f64 * 0.5
            + self.output as f64 * 6.0)
            / 1_000_000.0
            * long
            * tier
            * region
    }
}
pub fn number(n: u64) -> String {
    let digits = n.to_string();
    let mut s = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            s.push(',');
        }
        s.push(c);
    }
    s
}
pub fn money(n: f64) -> String {
    let mut s = format!("{n:.10}");
    while s.ends_with('0') && s.len() - s.find('.').unwrap_or(s.len()) - 1 > 2 {
        s.pop();
    }
    let (whole, decimal) = s.split_once('.').unwrap_or((&s, "00"));
    format!(
        "{}.{}",
        whole
            .parse::<u64>()
            .map(number)
            .unwrap_or_else(|_| whole.into()),
        decimal
    )
}
