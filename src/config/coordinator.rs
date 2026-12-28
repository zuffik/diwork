//! `coordinator.toml`: where runners of other machines connect.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::Path;

use anyhow::{Context, ensure};
use serde::Deserialize;

/// Used when an address comes without one.
pub const PORT: u16 = 7420;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoordinatorConfig {
    /// Nobody proves who they are there, so it has to be an address that only trusted
    /// machines can reach.
    #[serde(default)]
    pub listen: Vec<SocketAddr>,
}

/// Without a file there is only the socket.
pub fn load_coordinator(path: &Path) -> anyhow::Result<CoordinatorConfig> {
    let in_file = || path.display().to_string();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Default::default()),
        Err(e) => return Err(e).with_context(in_file),
    };
    let config: CoordinatorConfig = toml::from_str(&text).with_context(in_file)?;
    for address in &config.listen {
        check_listen(address).with_context(in_file)?;
    }
    Ok(config)
}

pub fn check_listen(address: &SocketAddr) -> anyhow::Result<()> {
    ensure!(
        !address.ip().is_unspecified(),
        "`listen` must be one address of this machine, not {}: everybody in every network \
         could reach it, and nobody has to prove who they are",
        address.ip()
    );
    Ok(())
}

/// Reads an address with or without a port.
pub fn parse_listen(text: &str) -> anyhow::Result<SocketAddr> {
    let address = text.parse();
    let address = address.or_else(|_| text.parse().map(|ip| SocketAddr::new(ip, PORT)));
    let address =
        address.with_context(|| format!("`{text}` is not an address like 192.0.2.1:{PORT}"))?;
    check_listen(&address)?;
    Ok(address)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_for_everybody_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("coordinator.toml");
        assert!(load_coordinator(&file).unwrap().listen.is_empty());
        std::fs::write(&file, "listen = [\"127.0.0.1:7420\"]").unwrap();
        let expected = parse_listen("127.0.0.1").unwrap();
        assert_eq!(load_coordinator(&file).unwrap().listen, [expected]);
        for all in ["0.0.0.0:7420", "[::]:7420"] {
            std::fs::write(&file, format!("listen = [\"{all}\"]")).unwrap();
            let error = format!("{:#}", load_coordinator(&file).unwrap_err());
            assert!(error.contains("one address of this machine"), "{error}");
            assert!(parse_listen(all).is_err());
        }
        assert!(parse_listen("box.example").is_err());
    }
}
