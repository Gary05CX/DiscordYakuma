use crate::types::{cut_utf16, utf16_len};
use regex::Regex;
fn re(pattern: &str) -> Regex {
    Regex::new(pattern).expect("constant regular expression")
}
pub fn without_bot_mention(text: &str, bot: &str) -> String {
    text.replace(&format!("<@{bot}>"), "")
        .replace(&format!("<@!{bot}>"), "")
        .trim()
        .into()
}
pub fn language_prompt(text: &str) -> &'static str {
    let own = re(r"(?s)```.*?```|`[^`\n]+`").replace_all(text, "");
    let own = re(r"(?m)^\s*>.*$").replace_all(&own, "").into_owned();
    let own = re(r"https?://\S+").replace_all(&own, "");
    if re("唔|冇|嘅|喺|佢|啲|咗|嚟|畀|哋|咁|係咪|點解|點樣|乜嘢|而家").is_match(&own)
    {
        "用自然的香港粵語（繁體字）回答。"
    } else if re(r"[\p{Hiragana}\p{Katakana}\p{Hangul}\p{Cyrillic}\p{Arabic}]").is_match(&own)
        || !re(r"\p{Han}").is_match(&own) && re(r"\p{L}{2,}").is_match(&own)
    {
        "以目前使用者明確使用的語言回答。"
    } else {
        "使用臺灣繁體中文與臺灣常用詞。閒聊用 Discord 裡自然的口語，解說和步驟用清楚的書面語。"
    }
}
pub fn runaway(text: &str) -> bool {
    re(r"(?:[}\]]\s*`{3,}\s*){4}[}\]`\s…]*$").is_match(text)
}
pub fn public_reply(text: &str) -> Option<String> {
    if runaway(text) {
        return None;
    }
    let mut visible = re(r"(?i)&lt;(/?(?:think|thinking|reasoning|analysis)\b.*?)&gt;")
        .replace_all(text, "<$1>")
        .into_owned();
    for tag in ["think", "thinking", "reasoning", "analysis"] {
        visible = re(&format!(
            r"(?is)<{tag}\b[^>]*>.*?</{tag}\s*>|\[{tag}\].*?\[/{tag}\]"
        ))
        .replace_all(&visible, "")
        .into_owned();
    }
    visible =
        re(r"(?ims)^```(?:think|thinking|reasoning|analysis)[ \t]*\r?\n.*?(?:^```[ \t]*\r?$|\z)")
            .replace_all(&visible, "")
            .into_owned();
    let code = re(r"(?s)```.*?```|`[^`\n]+`");
    let mut cleaned = String::new();
    let mut start = 0;
    for m in code.find_iter(&visible) {
        let (part, ended) = clean_prose(&visible[start..m.start()]);
        cleaned.push_str(&part);
        if ended {
            return finish(&cleaned);
        }
        cleaned.push_str(m.as_str());
        start = m.end();
    }
    cleaned.push_str(&clean_prose(&visible[start..]).0);
    finish(&cleaned)
}
fn clean_prose(s: &str) -> (String, bool) {
    let sources = re(
        r"(?im)^[ \t]*(?:#{1,6}[ \t]+)?(?:\*\*)?(?:來源|資料來源|參考資料|參考來源|sources?|references?|citations?)(?:\*\*)?[ \t]*(?:[:：]|$)",
    );
    let source = sources.find(s);
    let body = &s[..source.map_or(s.len(), |m| m.start())];
    let body = re(r"(?i)!?\[([^\]\n]+)\]\((?:https?://|//)[^)]+\)").replace_all(body, "$1");
    let body = re(r"(?i)<?(?:https?://|www\.)[^\s<>]+>?").replace_all(&body, "");
    let body = re(r"\[\^?\d+(?:\s*[,–-]\s*\d+)*\]|【\d+】|(?i)\[\[?source[_ -]?\d+\]?\]")
        .replace_all(&body, "")
        .into_owned();
    (body, source.is_some())
}
fn finish(s: &str) -> Option<String> {
    let s = s.trim();
    if s.is_empty() || re(r"(?i)(?:<|\[)/?(?:think|thinking|reasoning|analysis)\b").is_match(s) || re(r"(?im)^\s*(?:#{1,6}\s+)?(?:\*\*)?(?:思考(?:過程)?|推理(?:過程)?|思路|reasoning|analysis|chain of thought)(?:\*\*)?\s*[:：]").is_match(s){return None;}
    Some(if utf16_len(s) <= 2000 {
        s.into()
    } else {
        format!("{}…", cut_utf16(s, 1999))
    })
}
