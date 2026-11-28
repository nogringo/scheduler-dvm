use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use axum::http::Uri;

pub struct Target {
    pub host: String,
    pub port: u16,
}

pub fn target(url: &str) -> Option<Target> {
    let uri: Uri = url.parse().ok()?;
    let secure = match uri.scheme_str()? {
        "wss" => true,
        "ws" => false,
        _ => return None,
    };
    let host = uri.host()?.trim_start_matches('[').trim_end_matches(']').to_string();
    let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
    Some(Target { host, port })
}

/// True when the url names a private host directly (a literal address or localhost).
/// Hostnames are checked again after DNS resolution, at connect time.
pub fn names_private_host(url: &str) -> bool {
    let Some(target) = target(url) else {
        return false;
    };
    if target.host.eq_ignore_ascii_case("localhost") || target.host.ends_with(".localhost") {
        return true;
    }
    match target.host.parse::<IpAddr>() {
        Ok(ip) => !is_public(ip),
        Err(_) => false,
    }
}

pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => is_public_v4(v4),
            None => is_public_v6(v6),
        },
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || a == 0
        || (a == 100 && (64..128).contains(&b)))
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let first = ip.segments()[0];
    !(ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (first & 0xfe00) == 0xfc00
        || (first & 0xffc0) == 0xfe80)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_addresses() {
        for private in ["127.0.0.1", "10.1.2.3", "192.168.1.1", "169.254.169.254", "100.64.0.1", "::1", "fd00::1", "fe80::1", "::ffff:127.0.0.1"] {
            assert!(!is_public(private.parse().unwrap()), "{private}");
        }
        for public in ["1.1.1.1", "8.8.8.8", "2606:4700::1111"] {
            assert!(is_public(public.parse().unwrap()), "{public}");
        }
    }

    #[test]
    fn spots_private_urls() {
        assert!(names_private_host("ws://localhost:7777"));
        assert!(names_private_host("ws://127.0.0.1:7777"));
        assert!(names_private_host("wss://[::1]/"));
        assert!(!names_private_host("wss://relay.primal.net"));
    }
}
