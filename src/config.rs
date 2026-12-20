use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use nostr::prelude::{Keys, PublicKey, RelayUrl};
use serde::Deserialize;

use crate::publisher::Proxy;

pub const SECRET_KEY_ENV: &str = "SCHEDULER_DVM_SECRET_KEY";

/// Static configuration: what must not change from the admin UI.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub public_url: String,
    pub data_dir: PathBuf,
    #[serde(default)]
    pub secret_key_file: Option<PathBuf>,
    #[serde(default)]
    pub admins: Vec<String>,
    #[serde(default)]
    pub trust_proxy_headers: bool,
    /// Bearer token for `/metrics`. Without one, `/metrics` is not served.
    #[serde(default)]
    pub metrics_token: Option<String>,
    /// SOCKS5 proxy for scheduled events, such as Tor: `socks5://127.0.0.1:9050`.
    #[serde(default)]
    pub publish_proxy: Option<String>,
    /// Starts without public relays: neither announced on them nor listening to them.
    #[serde(default)]
    pub unlisted: bool,
    #[serde(default)]
    pub admin: AdminConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdminConfig {
    pub allow_content_reveal: bool,
    pub session_hours: u64,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            allow_content_reveal: true,
            session_hours: 12,
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        let mut config: Config =
            toml::from_str(&text).with_context(|| format!("invalid {}", path.display()))?;
        config.apply_env()?;
        config.validate()?;
        Ok(config)
    }

    fn apply_env(&mut self) -> anyhow::Result<()> {
        if let Ok(listen) = std::env::var("SCHEDULER_DVM_LISTEN") {
            self.listen = listen.parse().context("invalid SCHEDULER_DVM_LISTEN")?;
        }
        if let Ok(url) = std::env::var("SCHEDULER_DVM_PUBLIC_URL") {
            self.public_url = url;
        }
        if let Ok(dir) = std::env::var("SCHEDULER_DVM_DATA_DIR") {
            self.data_dir = dir.into();
        }
        if let Ok(admins) = std::env::var("SCHEDULER_DVM_ADMINS") {
            self.admins = admins.split(',').map(str::trim).filter(|a| !a.is_empty()).map(String::from).collect();
        }
        if let Ok(trust) = std::env::var("SCHEDULER_DVM_TRUST_PROXY_HEADERS") {
            self.trust_proxy_headers = trust.parse().context("SCHEDULER_DVM_TRUST_PROXY_HEADERS must be true or false")?;
        }
        if let Ok(token) = std::env::var("SCHEDULER_DVM_METRICS_TOKEN") {
            self.metrics_token = Some(token).filter(|t| !t.is_empty());
        }
        if let Ok(proxy) = std::env::var("SCHEDULER_DVM_PUBLISH_PROXY") {
            self.publish_proxy = Some(proxy).filter(|p| !p.is_empty());
        }
        if let Ok(unlisted) = std::env::var("SCHEDULER_DVM_UNLISTED") {
            self.unlisted = unlisted.parse().context("SCHEDULER_DVM_UNLISTED must be true or false")?;
        }
        Ok(())
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.public_url.trim().is_empty() {
            bail!("public_url is not set: put it in the config file or in SCHEDULER_DVM_PUBLIC_URL");
        }
        RelayUrl::parse(&self.public_url)
            .with_context(|| format!("public_url is not a relay url: {}", self.public_url))?;
        self.admin_keys()?;
        if self.metrics_token.as_ref().is_some_and(|t| t.len() < 16) {
            bail!("metrics_token must have at least 16 characters");
        }
        self.publish_proxy()?;
        Ok(())
    }

    pub fn publish_proxy(&self) -> anyhow::Result<Option<Proxy>> {
        self.publish_proxy.as_deref().map(Proxy::parse).transpose()
    }

    pub fn admin_keys(&self) -> anyhow::Result<Vec<PublicKey>> {
        self.admins
            .iter()
            .map(|a| PublicKey::parse(a).with_context(|| format!("invalid admin pubkey: {a}")))
            .collect()
    }

    /// Reads the DVM key from the environment, or else from `secret_key_file`.
    pub fn secret_key(&self) -> anyhow::Result<Keys> {
        if let Ok(secret) = std::env::var(SECRET_KEY_ENV) {
            return Keys::parse(secret.trim()).with_context(|| format!("invalid {SECRET_KEY_ENV}"));
        }
        let Some(path) = &self.secret_key_file else {
            bail!("no secret key: set secret_key_file or {SECRET_KEY_ENV}");
        };
        warn_if_readable_by_others(path);
        let secret = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        Keys::parse(secret.trim()).with_context(|| format!("invalid key in {}", path.display()))
    }
}

#[cfg(unix)]
fn warn_if_readable_by_others(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = std::fs::metadata(path)
        && meta.permissions().mode() & 0o077 != 0 {
            tracing::warn!("{} is readable by other users, run chmod 600 on it", path.display());
        }
}

#[cfg(not(unix))]
fn warn_if_readable_by_others(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_documented_example() {
        let config: Config = toml::from_str(
            r#"
            listen = "127.0.0.1:7777"
            public_url = "wss://dvm.example.com"
            data_dir = "/var/lib/scheduler-dvm"
            secret_key_file = "/etc/scheduler-dvm/secret.key"
            admins = []
            trust_proxy_headers = true

            [admin]
            allow_content_reveal = true
            session_hours = 12
            "#,
        )
        .unwrap();
        config.validate().unwrap();
        assert!(config.trust_proxy_headers);
    }

    #[test]
    fn parses_the_deploy_examples() {
        let systemd: Config = toml::from_str(include_str!("../deploy/systemd.toml")).unwrap();
        systemd.validate().unwrap();
        let mut docker: Config = toml::from_str(include_str!("../deploy/docker.toml")).unwrap();
        assert!(docker.validate().is_err(), "the image must not run without a public url");
        docker.public_url = "wss://dvm.example.com".into();
        docker.validate().unwrap();
    }

    #[test]
    fn rejects_unknown_fields() {
        let result: Result<Config, _> = toml::from_str(
            r#"
            listen = "127.0.0.1:7777"
            public_url = "wss://dvm.example.com"
            data_dir = "/tmp"
            lisen = "typo"
            "#,
        );
        assert!(result.is_err());
    }
}
