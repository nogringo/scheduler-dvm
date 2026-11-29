use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail};
use axum::http::Uri;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_socks::tcp::Socks5Stream;

/// The SOCKS5 proxy scheduled events go out through, so target relays do not see the DVM's address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proxy {
    host: String,
    port: u16,
}

impl Proxy {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        let uri: Uri = value.parse().with_context(|| format!("publish_proxy is not a url: {value}"))?;
        match uri.scheme_str() {
            Some("socks5") => {}
            Some("socks5h") => {
                bail!("publish_proxy: socks5h is not supported, the DVM resolves relay hostnames itself to refuse private addresses")
            }
            _ => bail!("publish_proxy must be a socks5:// url: {value}"),
        }
        let authority = uri.authority().context("publish_proxy has no host")?;
        if authority.as_str().contains('@') {
            bail!("publish_proxy takes no credentials: the DVM picks new ones for each connection");
        }
        let port = authority.port_u16().context("publish_proxy needs a port, for example socks5://127.0.0.1:9050")?;
        let host = authority.host().trim_start_matches('[').trim_end_matches(']').to_string();
        Ok(Self { host, port })
    }

    /// A TCP stream to `target` through the proxy, ready for the websocket handshake.
    pub async fn connect(&self, target: SocketAddr, limit: Duration) -> Result<TcpStream, String> {
        let socket = match timeout(limit, TcpStream::connect((self.host.as_str(), self.port))).await {
            Ok(Ok(socket)) => socket,
            Ok(Err(e)) => return Err(format!("proxy connection failed: {e}")),
            Err(_) => return Err("proxy connection timeout".into()),
        };
        // Tor builds a separate circuit for each username and password (IsolateSOCKSAuth).
        let (username, password) = (random_token(), random_token());
        match timeout(limit, Socks5Stream::connect_with_password_and_socket(socket, target, &username, &password)).await {
            Ok(Ok(stream)) => Ok(stream.into_inner()),
            Ok(Err(e)) => Err(format!("proxy could not connect: {e}")),
            Err(_) => Err("proxy connect timeout".into()),
        }
    }
}

fn random_token() -> String {
    format!("{:016x}", rand::random::<u64>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_socks5_urls_only() {
        assert_eq!(Proxy::parse("socks5://tor:9050").unwrap(), Proxy { host: "tor".into(), port: 9050 });
        assert_eq!(Proxy::parse("socks5://[::1]:9050").unwrap(), Proxy { host: "::1".into(), port: 9050 });
        for (value, error) in [
            ("socks5h://tor:9050", "socks5h is not supported"),
            ("http://tor:9050", "must be a socks5:// url"),
            ("socks5://user:pass@tor:9050", "takes no credentials"),
            ("socks5://tor", "needs a port"),
        ] {
            let message = Proxy::parse(value).unwrap_err().to_string();
            assert!(message.contains(error), "{value}: {message}");
        }
    }
}
