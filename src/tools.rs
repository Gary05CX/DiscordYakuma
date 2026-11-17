use crate::{
    model::{bounded_body, client},
    types::{Attachment, cut_utf16},
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, io::Cursor, process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use url::Url;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Evidence {
    pub title: String,
    pub snippet: String,
    pub url: String,
}
pub fn public_query(query: &str) -> Option<String> {
    let q = query.split_whitespace().collect::<Vec<_>>().join(" ");
    let bad=regex::Regex::new(r"(?i)@|https?:|www\.|discord\.gg|\d{8,}|\+\d[\d ()-]{7,}|\b(?:api[_ -]?key|bearer|password|token)\b").expect("constant regex");
    ((2..=160).contains(&q.encode_utf16().count()) && !bad.is_match(&q)).then_some(q)
}
#[async_trait]
pub trait WebSearch: Send + Sync {
    async fn search(&self, query: &str) -> Result<Vec<Evidence>>;
}
pub struct Searxng {
    base: String,
    client: reqwest::Client,
}
impl Searxng {
    pub fn new(base: String) -> Result<Self> {
        crate::config::api_url(&base)?;
        Ok(Self {
            base,
            client: client()?,
        })
    }
}
#[async_trait]
impl WebSearch for Searxng {
    async fn search(&self, query: &str) -> Result<Vec<Evidence>> {
        let mut url = Url::parse(&format!("{}/search", self.base.trim_end_matches('/')))?;
        url.query_pairs_mut()
            .append_pair("q", query)
            .append_pair("format", "json");
        let response = self
            .client
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        ensure!(response.status().is_success(), "search_http_error");
        let value: serde_json::Value =
            serde_json::from_slice(&bounded_body(response, 2 * 1024 * 1024).await?)?;
        let mut seen = HashSet::new();
        let mut out = vec![];
        for item in value["results"]
            .as_array()
            .context("search results missing")?
        {
            let (Some(title), Some(url)) = (item["title"].as_str(), item["url"].as_str()) else {
                continue;
            };
            let Ok(u) = Url::parse(url) else { continue };
            if !["https", "http"].contains(&u.scheme())
                || !u.username().is_empty()
                || u.password().is_some()
                || !seen.insert(u.to_string())
            {
                continue;
            }
            out.push(Evidence {
                title: cut_utf16(title, 200),
                snippet: cut_utf16(item["content"].as_str().unwrap_or(""), 600),
                url: u.to_string(),
            });
            if out.len() == 5 {
                break;
            }
        }
        Ok(out)
    }
}
pub fn eligible_image(a: &Attachment) -> bool {
    let Ok(u) = Url::parse(&a.url) else {
        return false;
    };
    let type_ok = matches!(a.content_type.as_deref(), Some("image/png" | "image/jpeg"))
        || a.content_type.is_none()
            && regex::Regex::new(r"(?i)\.(?:png|jpe?g)$")
                .expect("constant regex")
                .is_match(&a.filename);
    u.scheme() == "https"
        && ["cdn.discordapp.com", "media.discordapp.net"].contains(&u.host_str().unwrap_or(""))
        && u.port().is_none()
        && u.username().is_empty()
        && u.password().is_none()
        && u.path().starts_with("/attachments/")
        && (1..=5 * 1024 * 1024).contains(&a.bytes)
        && u64::from(a.width.unwrap_or(0)) * u64::from(a.height.unwrap_or(0)) <= 12_000_000
        && type_ok
}
#[async_trait]
pub trait ImageReader: Send + Sync {
    async fn read(&self, image: &Attachment) -> Result<String>;
}
pub struct Tesseract {
    client: reqwest::Client,
}
impl Tesseract {
    pub fn new() -> Result<Self> {
        Ok(Self { client: client()? })
    }
}
pub fn prepare_image(bytes: &[u8]) -> Result<Vec<u8>> {
    use image::ImageDecoder;
    let mut reader = image::ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
    ensure!(
        matches!(
            reader.format(),
            Some(image::ImageFormat::Png | image::ImageFormat::Jpeg)
        ),
        "unsupported_image"
    );
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(96 * 1024 * 1024);
    limits.max_image_width = Some(12000000);
    limits.max_image_height = Some(12000000);
    reader.limits(limits);
    let mut decoder = reader.into_decoder()?;
    let (w, h) = decoder.dimensions();
    ensure!(u64::from(w) * u64::from(h) <= 12_000_000, "image_too_large");
    let orientation = decoder.orientation()?;
    let mut img = image::DynamicImage::from_decoder(decoder)?;
    img.apply_orientation(orientation);
    if img.width() > 2200 || img.height() > 2200 {
        img = img.resize(2200, 2200, image::imageops::FilterType::Triangle);
    }
    let mut png = Cursor::new(Vec::new());
    img.write_to(&mut png, image::ImageFormat::Png)?;
    Ok(png.into_inner())
}
#[async_trait]
impl ImageReader for Tesseract {
    async fn read(&self, a: &Attachment) -> Result<String> {
        ensure!(eligible_image(a), "unsupported_image");
        let response = self
            .client
            .get(&a.url)
            .timeout(Duration::from_secs(5))
            .send()
            .await?;
        ensure!(response.status().is_success(), "image_unavailable");
        let bytes = bounded_body(response, 5 * 1024 * 1024).await?;
        let png = tokio::task::spawn_blocking(move || prepare_image(&bytes)).await??;
        let mut cmd = tokio::process::Command::new("tesseract");
        cmd.args([
            "stdin",
            "stdout",
            "-l",
            "chi_tra+chi_sim+eng",
            "--psm",
            "11",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .env_clear();
        for k in ["PATH", "LANG", "TESSDATA_PREFIX"] {
            if let Ok(v) = std::env::var(k) {
                cmd.env(k, v);
            }
        }
        cmd.env("OMP_THREAD_LIMIT", "1");
        let mut child = cmd.spawn().context("ocr_unavailable")?;
        let mut stdin = child.stdin.take().context("ocr stdin")?;
        let mut stdout = child.stdout.take().context("ocr stdout")?.take(1024 * 1024);
        let result = tokio::time::timeout(Duration::from_secs(8), async {
            let write = async {
                stdin.write_all(&png).await?;
                stdin.shutdown().await?;
                drop(stdin);
                Result::<()>::Ok(())
            };
            let read = async {
                let mut text = String::new();
                stdout.read_to_string(&mut text).await?;
                Result::<String>::Ok(text)
            };
            let (_, text) = tokio::try_join!(write, read)?;
            ensure!(child.wait().await?.success(), "ocr_failed");
            Ok::<_, anyhow::Error>(cut_utf16(text.trim(), 1200))
        })
        .await??;
        Ok(result)
    }
}
