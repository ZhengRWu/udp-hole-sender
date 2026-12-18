use std::fmt;
use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// Classic NAT taxonomy (RFC 3489 / RFC 4787 terminology).
///
/// * `FullCone` — endpoint-independent mapping + endpoint-independent filtering
/// * `RestrictedCone` — endpoint-independent mapping + address-dependent filtering
/// * `PortRestrictedCone` — endpoint-independent mapping + address-and-port filtering
/// * `Symmetric` — address/port-dependent mapping
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NatType {
    FullCone,
    RestrictedCone,
    PortRestrictedCone,
    Symmetric,
    #[serde(other)]
    Unknown,
}

impl NatType {
    /// Short English identifier used on the wire and in logs.
    pub fn code(self) -> &'static str {
        match self {
            NatType::FullCone => "full_cone",
            NatType::RestrictedCone => "restricted_cone",
            NatType::PortRestrictedCone => "port_restricted_cone",
            NatType::Symmetric => "symmetric",
            NatType::Unknown => "unknown",
        }
    }

    /// Human readable Chinese label used by the desktop client.
    pub fn label_zh(self) -> &'static str {
        match self {
            NatType::FullCone => "全锥型",
            NatType::RestrictedCone => "限制型",
            NatType::PortRestrictedCone => "端口限制型",
            NatType::Symmetric => "对称型",
            NatType::Unknown => "未知类型",
        }
    }

    /// English label shown as secondary text in the UI.
    pub fn label_en(self) -> &'static str {
        match self {
            NatType::FullCone => "Full Cone",
            NatType::RestrictedCone => "Restricted Cone",
            NatType::PortRestrictedCone => "Port-Restricted Cone",
            NatType::Symmetric => "Symmetric",
            NatType::Unknown => "Unknown",
        }
    }

    pub fn is_symmetric(self) -> bool {
        matches!(self, NatType::Symmetric)
    }

    /// Whether a direct punch is worth attempting for this pair of NAT types.
    ///
    /// Endpoint-independent NATs can always be punched when paired with each
    /// other. A symmetric NAT can still reach a full-cone peer because the
    /// full-cone side latches onto the source address of the incoming punch.
    /// Every other combination involving a symmetric NAT needs port prediction
    /// and therefore goes straight to the relay (TURN-style fallback).
    pub fn can_punch_direct(local: NatType, remote: NatType) -> bool {
        use NatType::*;
        let blocked = |a: NatType, b: NatType| {
            a == Symmetric && matches!(b, Symmetric | RestrictedCone | PortRestrictedCone)
        };
        !(blocked(local, remote) || blocked(remote, local))
    }
}

impl fmt::Display for NatType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// Addresses of the STUN-like probe endpoints on the signaling server.
///
/// * `primary`  — IP1:P1
/// * `alt_ip`   — IP2:P1 (same port, different IP), only when a second IP exists
/// * `alt_port` — IP1:P2 (same IP, different port)
/// * `alt_both` — IP2:P2, used as the "different destination" for mapping tests
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NatConfig {
    pub primary: SocketAddr,
    pub alt_ip: Option<SocketAddr>,
    pub alt_port: SocketAddr,
    pub alt_both: Option<SocketAddr>,
    /// True when the server could bind a second IP. Only the alternate-IP
    /// reply test can tell Full Cone (accepts a new IP) apart from Restricted
    /// Cone (accepts only the same IP on another port). Without it a Full Cone
    /// NAT is conservatively classified as Restricted Cone.
    #[serde(default)]
    pub alt_ip_available: bool,
}
