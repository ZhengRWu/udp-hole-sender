//! WebSocket signaling protocol (JSON text frames).
//!
//! The signaling server only helps peers discover each other and allocates
//! relay sessions. File bytes never pass through the signaling WebSocket.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

use crate::nat::{NatConfig, NatType};

/// Alphabet for 6-character room codes. Ambiguous characters (0/O, 1/I) are
/// omitted so codes can be read aloud or typed from a screenshot.
pub const ROOM_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
pub const ROOM_CODE_LEN: usize = 6;

/// Uppercase and validate a user-entered room code.
pub fn normalize_room_code(input: &str) -> Option<String> {
    let cleaned: String = input
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if cleaned.len() == ROOM_CODE_LEN
        && cleaned.bytes().all(|b| ROOM_ALPHABET.contains(&b))
    {
        Some(cleaned)
    } else {
        None
    }
}

pub fn is_valid_room_code(code: &str) -> bool {
    normalize_room_code(code).is_some()
}

/// Public information about a peer, shared when a room is paired.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: u64,
    pub name: String,
    pub nat: NatType,
    pub public_addr: Option<SocketAddr>,
}

/// Application-level payloads relayed between the two peers of a room.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SignalPayload {
    /// Candidate addresses to punch towards, plus the sender's NAT view.
    Candidates {
        candidates: Vec<SocketAddr>,
        nat: NatType,
        public_addr: Option<SocketAddr>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    /// Create a new room (`create = true`) or join an existing waiting room.
    Join {
        room: String,
        create: bool,
        name: String,
        nat: NatType,
        public_addr: Option<SocketAddr>,
    },
    /// Relay an application payload to the other peer in the same room.
    Signal { to: u64, payload: SignalPayload },
    /// Ask the server to allocate (or return) the UDP relay session for the room.
    AllocateRelay { to: u64 },
    /// Leave the current room; the other peer receives `PeerLeft`.
    Leave,
    Ping { ts: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    /// First frame after the WebSocket is established.
    Welcome {
        peer_id: u64,
        nat_config: NatConfig,
        /// Short random suffix the client appends to its base name.
        suffix: String,
    },
    /// The room was created and is waiting for a second peer.
    RoomWaiting { room: String },
    /// Both peers are present. `session_id` + `token` authenticate UDP packets.
    RoomPaired {
        room: String,
        peer: PeerInfo,
        session_id: u64,
        token: u64,
    },
    /// The other peer left or disconnected. A host stays in the waiting room.
    PeerLeft { peer_id: u64 },
    /// Relayed application payload.
    Signal { from: u64, payload: SignalPayload },
    /// TURN-style relay session for the current pair of peers.
    RelayAllocated {
        relay_addr: SocketAddr,
        session_id: u64,
        token: u64,
        peer_ids: [u64; 2],
    },
    Pong { ts: u64 },
    Error { code: String, message: String },
}

pub mod error_code {
    pub const BAD_REQUEST: &str = "bad_request";
    pub const BAD_ROOM_CODE: &str = "bad_room_code";
    pub const ROOM_EXISTS: &str = "room_exists";
    pub const ROOM_NOT_FOUND: &str = "room_not_found";
    pub const ROOM_FULL: &str = "room_full";
    pub const NOT_IN_ROOM: &str = "not_in_room";
    pub const PEER_NOT_FOUND: &str = "peer_not_found";
    pub const NOT_PAIRED: &str = "not_paired";
    pub const RELAY_UNAVAILABLE: &str = "relay_unavailable";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_code_rules() {
        assert_eq!(normalize_room_code(" ab2-cd3 ").as_deref(), Some("AB2CD3"));
        assert!(normalize_room_code("AB2CD").is_none()); // too short
        assert!(normalize_room_code("AB2CD0").is_none()); // 0 not in alphabet
        assert!(normalize_room_code("AB2CDI").is_none()); // I not in alphabet
        assert!(normalize_room_code("AB2CD3X").is_none());
    }

    #[test]
    fn signaling_json_shapes() {
        let raw = r#"{"type":"join","room":"AB2CD3","create":true,"name":"n","nat":"symmetric","public_addr":"127.0.0.1:4000"}"#;
        let msg: ClientMsg = serde_json::from_str(raw).unwrap();
        assert!(matches!(msg, ClientMsg::Join { create: true, .. }));

        let msg = ServerMsg::RoomPaired {
            room: "AB2CD3".into(),
            peer: PeerInfo {
                id: 2,
                name: "peer".into(),
                nat: NatType::FullCone,
                public_addr: Some("127.0.0.1:5000".parse().unwrap()),
            },
            session_id: 1,
            token: 2,
        };
        let text = serde_json::to_string(&msg).unwrap();
        assert!(text.contains("\"type\":\"room_paired\""));
        let back: ServerMsg = serde_json::from_str(&text).unwrap();
        assert_eq!(back, msg);
    }
}
