//! Tiny STUN-like probe protocol used to discover the client's reflexive
//! address and classify its NAT behaviour.
//!
//! Wire format (big endian):
//!
//! Request  = magic "UHPN" | version u8 | mode u8 | txid u64            (14 bytes)
//! Response = magic "UHPN" | version u8 | mode u8 | txid u64
//!            | family u8 | ip bytes | port u16 | flags u8

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use serde::{Deserialize, Serialize};

use crate::nat::NatType;

pub const PROBE_MAGIC: &[u8; 4] = b"UHPN";
pub const PROBE_VERSION: u8 = 1;
pub const PROBE_REQUEST_LEN: usize = 14;
pub const FLAG_ALT_IP_AVAILABLE: u8 = 0x01;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ProbeMode {
    /// Reply directly from the socket that received the request.
    Direct = 0,
    /// Received on the primary socket, reply from the alternate-IP socket.
    ReplyAltIp = 1,
    /// Received on the primary socket, reply from the alternate-port socket.
    ReplyAltPort = 2,
}

impl ProbeMode {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Direct),
            1 => Some(Self::ReplyAltIp),
            2 => Some(Self::ReplyAltPort),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProbeRequest {
    pub mode: ProbeMode,
    pub txid: u64,
}

impl ProbeRequest {
    pub fn encode(&self) -> [u8; PROBE_REQUEST_LEN] {
        let mut out = [0u8; PROBE_REQUEST_LEN];
        out[0..4].copy_from_slice(PROBE_MAGIC);
        out[4] = PROBE_VERSION;
        out[5] = self.mode as u8;
        out[6..14].copy_from_slice(&self.txid.to_be_bytes());
        out
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < PROBE_REQUEST_LEN || &data[0..4] != PROBE_MAGIC || data[4] != PROBE_VERSION {
            return None;
        }
        let mode = ProbeMode::from_u8(data[5])?;
        let mut tx = [0u8; 8];
        tx.copy_from_slice(&data[6..14]);
        Some(Self {
            mode,
            txid: u64::from_be_bytes(tx),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProbeResponse {
    pub mode: ProbeMode,
    pub txid: u64,
    /// Source address of this UDP datagram as observed by the server.
    pub observed: SocketAddr,
    pub alt_ip_available: bool,
}

impl ProbeResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(40);
        out.extend_from_slice(PROBE_MAGIC);
        out.push(PROBE_VERSION);
        out.push(self.mode as u8);
        out.extend_from_slice(&self.txid.to_be_bytes());
        encode_addr(&mut out, self.observed);
        out.push(if self.alt_ip_available {
            FLAG_ALT_IP_AVAILABLE
        } else {
            0
        });
        out
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < PROBE_REQUEST_LEN + 8
            || &data[0..4] != PROBE_MAGIC
            || data[4] != PROBE_VERSION
        {
            return None;
        }
        let mode = ProbeMode::from_u8(data[5])?;
        let mut tx = [0u8; 8];
        tx.copy_from_slice(&data[6..14]);
        let (observed, used) = decode_addr(&data[14..])?;
        let flags = *data.get(14 + used)?;
        Some(Self {
            mode,
            txid: u64::from_be_bytes(tx),
            observed,
            alt_ip_available: flags & FLAG_ALT_IP_AVAILABLE != 0,
        })
    }
}

/// Encode a socket address: family (4/6) + raw IP + big-endian port.
pub fn encode_addr(out: &mut Vec<u8>, addr: SocketAddr) {
    match addr.ip() {
        IpAddr::V4(ip) => {
            out.push(4);
            out.extend_from_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            out.push(6);
            out.extend_from_slice(&ip.octets());
        }
    }
    out.extend_from_slice(&addr.port().to_be_bytes());
}

/// Decode a socket address, returning it together with the number of bytes read.
pub fn decode_addr(data: &[u8]) -> Option<(SocketAddr, usize)> {
    let family = *data.first()?;
    match family {
        4 => {
            if data.len() < 7 {
                return None;
            }
            let ip = Ipv4Addr::new(data[1], data[2], data[3], data[4]);
            let port = u16::from_be_bytes([data[5], data[6]]);
            Some((SocketAddr::new(IpAddr::V4(ip), port), 7))
        }
        6 => {
            if data.len() < 19 {
                return None;
            }
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&data[1..17]);
            let port = u16::from_be_bytes([data[17], data[18]]);
            Some((SocketAddr::new(IpAddr::V6(Ipv6Addr::from(octets)), port), 19))
        }
        _ => None,
    }
}

/// Mapping behaviour of the NAT (RFC 4787).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MappingBehavior {
    EndpointIndependent,
    AddressDependent,
    Unknown,
}

/// Filtering behaviour of the NAT (RFC 4787).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilteringBehavior {
    EndpointIndependent,
    AddressDependent,
    AddressPortDependent,
    Unknown,
}

impl MappingBehavior {
    pub fn label_zh(self) -> &'static str {
        match self {
            MappingBehavior::EndpointIndependent => "端点无关映射",
            MappingBehavior::AddressDependent => "地址相关映射",
            MappingBehavior::Unknown => "未知映射",
        }
    }
}

impl FilteringBehavior {
    pub fn label_zh(self) -> &'static str {
        match self {
            FilteringBehavior::EndpointIndependent => "端点无关过滤",
            FilteringBehavior::AddressDependent => "地址相关过滤",
            FilteringBehavior::AddressPortDependent => "地址端口相关过滤",
            FilteringBehavior::Unknown => "未知过滤",
        }
    }
}

/// Full result of the NAT probe, including the raw behaviours so the UI can
/// explain *why* a classification was made.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NatReport {
    pub nat: NatType,
    pub public_addr: SocketAddr,
    pub mapped_alt: Option<SocketAddr>,
    pub mapping: MappingBehavior,
    pub filtering: FilteringBehavior,
    pub alt_ip_tested: bool,
    pub elapsed_ms: u64,
}

impl NatReport {
    /// Combine mapping and filtering observations into a classic NAT type.
    pub fn classify(
        mapped_primary: SocketAddr,
        mapped_alt: Option<SocketAddr>,
        alt_ip_response: Option<bool>,
        alt_port_response: Option<bool>,
    ) -> (NatType, MappingBehavior, FilteringBehavior) {
        // A NAT with endpoint-independent mapping keeps the external port no
        // matter which destination is contacted. Comparing the port also
        // handles hosts without any NAT whose wildcard UDP socket picks a
        // different loopback source IP (127.0.0.1 vs 127.0.0.2) for the
        // alternate destination while keeping the same port.
        let mapping = match mapped_alt {
            Some(alt) if alt == mapped_primary || alt.port() == mapped_primary.port() => {
                MappingBehavior::EndpointIndependent
            }
            Some(_) => MappingBehavior::AddressDependent,
            None => MappingBehavior::Unknown,
        };

        let filtering = match (alt_ip_response, alt_port_response) {
            (Some(true), _) => FilteringBehavior::EndpointIndependent,
            (_, Some(true)) => FilteringBehavior::AddressDependent,
            (_, Some(false)) => FilteringBehavior::AddressPortDependent,
            _ => FilteringBehavior::Unknown,
        };

        let nat = match mapping {
            MappingBehavior::AddressDependent => NatType::Symmetric,
            MappingBehavior::EndpointIndependent => match filtering {
                FilteringBehavior::EndpointIndependent => NatType::FullCone,
                FilteringBehavior::AddressDependent => NatType::RestrictedCone,
                FilteringBehavior::AddressPortDependent => NatType::PortRestrictedCone,
                FilteringBehavior::Unknown => NatType::Unknown,
            },
            MappingBehavior::Unknown => NatType::Unknown,
        };
        (nat, mapping, filtering)
    }
}
