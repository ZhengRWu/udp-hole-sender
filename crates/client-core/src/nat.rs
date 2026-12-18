//! NAT behaviour discovery client.
//!
//! The probe runs on the very same UDP socket that is later used for hole
//! punching, so the learned mapping is the one peers will actually see.
//!
//! Order matters: filtering tests are performed *before* any packet is sent to
//! an alternate IP, otherwise an address-dependent filter would be opened by
//! the mapping test and Port-Restricted NATs would look like Restricted ones.

use std::time::{Duration, Instant};

use punch_proto::{NatConfig, NatReport, ProbeMode, ProbeRequest, ProbeResponse};

use crate::io::UdpIo;

async fn probe_once(
    io: &mut UdpIo,
    dst: std::net::SocketAddr,
    mode: ProbeMode,
    attempts: u32,
    per_attempt: Duration,
) -> Option<ProbeResponse> {
    let mut buf = [0u8; 512];
    for _ in 0..attempts {
        let txid = loop {
            let v = rand::random::<u64>();
            if v != 0 {
                break v;
            }
        };
        let req = ProbeRequest { mode, txid };
        if io.send_to(&req.encode(), dst).await.is_err() {
            return None;
        }
        let deadline = Instant::now() + per_attempt;
        loop {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            match tokio::time::timeout(remaining, io.recv_from(&mut buf)).await {
                Ok(Ok((n, _src))) => {
                    if let Some(resp) = ProbeResponse::decode(&buf[..n]) {
                        if resp.txid == txid && resp.mode == mode {
                            return Some(resp);
                        }
                    }
                    // Unrelated datagram; keep waiting until the deadline.
                }
                _ => break,
            }
        }
    }
    None
}

/// Refresh the socket's public mapping right before hole punching.
///
/// The full NAT classification runs once after connecting, but the UDP socket
/// then stays idle while the user opens/joins a room. Many NATs expire idle UDP
/// bindings within 30-120 s; once expired, the next outbound packet gets a new
/// external port and the peer's punches aimed at the advertised (stale) port
/// are dropped even between two endpoint-independent NATs. A single quick
/// primary-server probe re-opens/re-learns the current mapping.
pub async fn refresh_public_addr(io: &mut UdpIo, cfg: &NatConfig) -> Option<std::net::SocketAddr> {
    probe_once(io, cfg.primary, ProbeMode::Direct, 2, Duration::from_millis(320))
        .await
        .map(|r| r.observed)
}

/// Discover the reflexive address and classify the NAT.
pub async fn run_nat_probe(io: &mut UdpIo, cfg: &NatConfig) -> Result<NatReport, String> {
    let started = Instant::now();

    // 1. Basic reachability + primary mapping.
    let primary = probe_once(io, cfg.primary, ProbeMode::Direct, 4, Duration::from_millis(450))
        .await
        .ok_or_else(|| {
            crate::i18n::tr(
                "NAT 探测超时：无法从探测服务器获得响应",
                "NAT probe timed out: no response from the probe server",
            )
            .to_string()
        })?;

    // 2. Filtering tests (must happen before talking to any alternate IP).
    let mut alt_ip_response = None;
    let mut alt_port_response = None;
    let mut alt_ip_tested = false;
    if cfg.alt_ip_available && cfg.alt_ip.is_some() {
        alt_ip_tested = true;
        let got = probe_once(
            io,
            cfg.primary,
            ProbeMode::ReplyAltIp,
            2,
            Duration::from_millis(420),
        )
        .await
        .is_some();
        alt_ip_response = Some(got);
    }
    if alt_ip_response != Some(true) {
        let got = probe_once(
            io,
            cfg.primary,
            ProbeMode::ReplyAltPort,
            2,
            Duration::from_millis(420),
        )
        .await
        .is_some();
        alt_port_response = Some(got);
    }

    // 3. Mapping behaviour: send from the same socket to a different destination.
    let alt_dst = cfg.alt_both.unwrap_or(cfg.alt_port);
    let alt = probe_once(io, alt_dst, ProbeMode::Direct, 3, Duration::from_millis(420)).await;
    let mapped_alt = alt.map(|r| r.observed);

    let (nat, mapping, filtering) = NatReport::classify(
        primary.observed,
        mapped_alt,
        alt_ip_response,
        alt_port_response,
    );

    Ok(NatReport {
        nat,
        public_addr: primary.observed,
        mapped_alt,
        mapping,
        filtering,
        alt_ip_tested,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}
