//! Coordinators on other machines.

use std::net::SocketAddr;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use serde::Deserialize;
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::interrupt::Interrupt;
use super::launchd::run_within;
use crate::config::coordinator::PORT;
use crate::proto::{ClientRequest, Request, Response, Snapshot};
use crate::wire::{Lines, send};

const ANSWERS_WITHIN: Duration = Duration::from_secs(5);
const TAILSCALE_WITHIN: Duration = Duration::from_secs(5);

/// A machine that may have a coordinator.
#[derive(Debug, Clone, PartialEq)]
pub struct Peer {
    pub name: String,
    pub address: String,
}

/// Adds the usual port to an address without one.
pub(super) fn with_port(address: &str) -> anyhow::Result<String> {
    if let Ok(ip) = address.parse() {
        return Ok(SocketAddr::new(ip, PORT).to_string());
    }
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().ok().filter(|p| *p > 0)),
        None => (address, Some(PORT)),
    };
    let is_host = |c: char| c.is_ascii_alphanumeric() || "[]:._-".contains(c);
    ensure!(
        !host.is_empty() && host.chars().all(is_host),
        "`{address}` is not an address, use one like 192.0.2.1:{PORT}"
    );
    let port = port.with_context(|| format!("`{address}` has no valid port"))?;
    Ok(format!("{host}:{port}"))
}

/// What the coordinator at an address says about itself, and our own address on the way
/// there.
pub(super) async fn ask(address: &str) -> anyhow::Result<(Snapshot, SocketAddr)> {
    let ask = async {
        let stream = TcpStream::connect(address).await?;
        let local = stream.local_addr()?;
        let (r, mut w) = stream.into_split();
        send(&mut w, &ClientRequest::from(Request::Status)).await?;
        let mut lines = Lines::new(BufReader::new(r));
        match lines.next::<Response>().await {
            Ok(Some(Response::Snapshot(snapshot))) => Ok((snapshot, local)),
            Ok(Some(Response::Error { message, .. })) => bail!(message),
            _ => bail!("whatever is there is no coordinator of diwork"),
        }
    };
    let answer = timeout(ANSWERS_WITHIN, ask).await;
    answer.ok().context("it does not answer")?
}

/// Those of `peers` that have a coordinator.
pub(super) async fn find(peers: Vec<Peer>) -> Vec<(Peer, Snapshot, SocketAddr)> {
    let mut asked = JoinSet::new();
    for peer in peers {
        asked.spawn(async move {
            let (snapshot, local) = ask(&peer.address).await.ok()?;
            Some((peer, snapshot, local))
        });
    }
    let mut found: Vec<_> = asked.join_all().await.into_iter().flatten().collect();
    found.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    found
}

/// The other machines of this Tailscale network, or none without it.
pub(super) fn tailnet(interrupt: &Interrupt) -> Vec<Peer> {
    let mut command = Command::new("tailscale");
    command.args(["status", "--json"]);
    let reply = run_within(command, TAILSCALE_WITHIN, interrupt);
    let reply = reply.ok().filter(|reply| reply.code == 0);
    reply.map(|reply| peers_in(&reply.text)).unwrap_or_default()
}

fn peers_in(status: &str) -> Vec<Peer> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Status {
        #[serde(default)]
        peer: Option<std::collections::BTreeMap<String, Entry>>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Entry {
        #[serde(default)]
        host_name: String,
        #[serde(default)]
        online: bool,
        #[serde(default, rename = "TailscaleIPs")]
        ips: Option<Vec<std::net::IpAddr>>,
    }
    let status = serde_json::from_str(status).unwrap_or(Status { peer: None });
    let peers = status.peer.unwrap_or_default().into_values();
    let online = peers.filter(|p| p.online);
    online
        .filter_map(|p| {
            let ip = p.ips?.into_iter().next()?;
            Some(Peer {
                name: p.host_name,
                address: SocketAddr::new(ip, PORT).to_string(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_may_leave_out_the_port() {
        for (given, address) in [
            ("192.0.2.1", "192.0.2.1:7420"),
            ("192.0.2.1:80", "192.0.2.1:80"),
            ("2001:db8::1", "[2001:db8::1]:7420"),
            ("box.example", "box.example:7420"),
            ("box:1", "box:1"),
        ] {
            assert_eq!(with_port(given).unwrap(), address);
        }
        for wrong in ["", ":1", "a b", "box:0", "box:x", "http://box"] {
            assert!(with_port(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn only_machines_that_are_there_are_asked() {
        let status = r#"{"Self": {"HostName": "me"}, "Peer": {
            "a": {"HostName": "desk", "Online": true, "TailscaleIPs": ["192.0.2.7", "fd7a::1"]},
            "b": {"HostName": "off", "Online": false, "TailscaleIPs": ["192.0.2.8"]},
            "c": {"HostName": "odd", "Online": true, "TailscaleIPs": null}}}"#;
        let desk = Peer {
            name: "desk".into(),
            address: "192.0.2.7:7420".into(),
        };
        assert_eq!(peers_in(status), [desk]);
        assert!(peers_in("{\"Peer\": null}").is_empty());
        assert!(peers_in("not json").is_empty());
    }
}
