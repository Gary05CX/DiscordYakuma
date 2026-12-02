use anyhow::{Result, ensure};
use discord_yakuma::{
    commands::registration_with_catchup,
    config::{Config, FileConfig},
    discord::DiscordRest,
    journal::{Journal, JournalError},
    runtime,
    store::Store,
};
use reqwest::Method;
use serde_json::json;

fn main() {
    // DuckDB also creates a WAL beside the database. Set its file creation mask
    // before Tokio starts any threads, including for paths in shared directories.
    #[cfg(unix)]
    unsafe {
        libc::umask(0o077);
    }
    run().unwrap_or_else(|error| {
        // Never format arbitrary HTTP/SQL errors: they can contain secrets or private payloads.
        runtime::report(if error.is::<JournalError>() {
            "journal_failed"
        } else {
            "command_or_startup_failed"
        });
        std::process::exit(1);
    });
}

// Offline commands never load an actual .env file. Supply environment variables explicitly.
#[tokio::main]
async fn run() -> Result<()> {
    execute().await
}
async fn execute() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let command = args.first().map(String::as_str).unwrap_or("help");
    match command {
        "help" | "--help" | "-h" => println!(
            "DiscordYakuma\n  config-check                       validate config without connecting\n  commands --scope guild|global --dry-run\n  commands --scope guild|global      register commands (explicit external write)\n  migrate                            initialize/migrate configured Yakuma-only DB\n  replay-journal                     replay Yakuma-only spool\n  run                                connect Discord and serve (explicit opt-in)"
        ),
        "config-check" => {
            let c = Config::load()?;
            println!(
                "{}",
                json!({"valid":true,"database":match c.database{discord_yakuma::config::Database::Duckdb(_)=>"duckdb",_=>"postgres"},"models":c.routes.iter().map(|r|&r.model).collect::<Vec<_>>(),"pricingProfile":"grok-4.7 (2026-11-17)"})
            );
        }
        "commands" => {
            let scope = args
                .windows(2)
                .find(|p| p[0] == "--scope")
                .map(|p| p[1].as_str());
            ensure!(
                matches!(scope, Some("guild" | "global")),
                "Usage: commands --scope guild|global [--dry-run]"
            );
            let global = scope == Some("global");
            let config_path = std::env::var("BOT_CONFIG_PATH").ok();
            let file = FileConfig::load(
                std::path::Path::new(config_path.as_deref().unwrap_or("config.json")),
                config_path.is_some(),
            )?;
            let payload = registration_with_catchup(global, &file.catchup);
            if args.iter().any(|a| a == "--dry-run") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({"scope":scope,"commands":payload}))?
                );
                return Ok(());
            }
            // Registration needs only Discord credentials, not model secrets or DB access.
            let token = std::env::var("DISCORD_TOKEN")?;
            let rest = DiscordRest::new(token, String::new(), Default::default())?;
            let app = rest
                .request(Method::GET, "/oauth2/applications/@me", None)
                .await?;
            let id = app["id"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("application ID missing"))?;
            if let Ok(expected) = std::env::var("DISCORD_APPLICATION_ID")
                && !expected.trim().is_empty()
            {
                ensure!(
                    expected == id,
                    "DISCORD_APPLICATION_ID does not match this bot token"
                );
            }
            let path = if global {
                format!("/applications/{id}/commands")
            } else {
                let guild = std::env::var("DISCORD_TEST_GUILD_ID")?;
                ensure!(
                    discord_yakuma::config::valid_id(&guild),
                    "invalid test guild ID"
                );
                format!("/applications/{id}/guilds/{guild}/commands")
            };
            // POST by command preserves unrelated commands, as the reference script does.
            for command in payload {
                rest.request(Method::POST, &path, Some(&command)).await?;
            }
            println!("Registered install, uninstall, remember, help, author, usage.");
        }
        "migrate" => {
            let config = Config::load()?;
            Store::open(config.database).await?;
            println!("Yakuma migration 1 verified.");
        }
        "replay-journal" => {
            let config = Config::load()?;
            let store = Store::open(config.database).await?;
            Journal::open(config.spool_dir, store)
                .await?
                .flush()
                .await?;
            println!("Yakuma journal replay complete.");
        }
        "run" => runtime::run(Config::load()?).await?,
        _ => anyhow::bail!("unknown command; use --help"),
    }
    Ok(())
}
