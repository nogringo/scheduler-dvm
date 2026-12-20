use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use nostr::prelude::*;
use scheduler_dvm::clock::SystemClock;
use scheduler_dvm::config::Config;
use scheduler_dvm::context::nprofile;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "A Nostr DVM that publishes signed events at a scheduled time")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the DVM.
    Run {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Check the configuration and the secret key, then exit.
    CheckConfig {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Write a new secret key file (mode 600) and print its npub.
    Keygen {
        #[arg(long)]
        out: PathBuf,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    match Cli::parse().command {
        Command::Run { config } => run(Config::load(&config)?).await,
        Command::CheckConfig { config } => {
            let config = Config::load(&config)?;
            let keys = config.secret_key()?;
            println!("configuration ok, DVM {}", keys.public_key().to_bech32()?);
            println!("address for clients: {}", nprofile(keys.public_key(), RelayUrl::parse(&config.public_url)?));
            Ok(())
        }
        Command::Keygen { out } => keygen(out),
    }
}

async fn run(config: Config) -> anyhow::Result<()> {
    let keys = config.secret_key()?;
    let (dvm, _) = scheduler_dvm::start(&config, keys, Arc::new(SystemClock)).await?;
    shutdown_signal().await;
    tracing::info!("shutting down");
    dvm.shutdown().await;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("cannot listen for SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

fn keygen(out: PathBuf) -> anyhow::Result<()> {
    if out.exists() {
        bail!("{} already exists", out.display());
    }
    let keys = Keys::generate();
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&out).with_context(|| format!("cannot create {}", out.display()))?;
    writeln!(file, "{}", keys.secret_key().to_secret_hex())?;
    println!("{}", keys.public_key().to_bech32()?);
    Ok(())
}
