//! UHP1 datagram format shared by direct peer-to-peer packets and the
//! TURN-style relay. Every UDP datagram starts with a 32-byte header:
//!
//! ```text
//! 0        4     5     6      8          16         24         32
//! +--------+-----+-----+------+----------+----------+----------+---------+
//! | "UHP1" | kind|flags| rsvd | session  |  token   |   from   | payload |
//! +--------+-----+-----+------+----------+----------+----------+---------+
//! ```
//!
//! Integers are big endian. `from` is the sender's peer id assigned by the
//! signaling server. `token` authenticates the packet as belonging to the
//! paired room; both peers receive it from the signaling server after pairing.

use serde::{Deserialize, Serialize};

use crate::HEADER_LEN;

pub const UDP_MAGIC: &[u8; 4] = b"UHP1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketKind {
    /// Direct NAT punch probe. Payload: nonce u64.
    Punch = 0x01,
    /// Reply to a punch. Payload: echoed nonce u64.
    PunchAck = 0x02,
    /// JSON `ControlMsg` payload.
    Control = 0x10,
    /// File chunk. Payload: transfer_id u64 | seq u32 | bytes.
    Data = 0x11,
    /// Per-chunk acknowledgement. Payload: transfer_id u64 | seq u32.
    DataAck = 0x12,
    /// Path keep-alive.
    Keepalive = 0x13,
    /// Client -> relay: register/renew this endpoint. Empty payload.
    RelayBind = 0x20,
    /// Relay -> client: bind accepted. Payload: peer_bound u8.
    RelayBindOk = 0x21,
    /// Relay -> client: the other peer is bound too. Empty payload.
    RelayPeerReady = 0x22,
    /// Relay -> client: forwarded datagram. Payload: complete inner UHP1 packet.
    RelayData = 0x23,
    /// Client -> relay: renew binding without changing state. Empty payload.
    RelayKeepalive = 0x24,
}

impl PacketKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0x01 => Self::Punch,
            0x02 => Self::PunchAck,
            0x10 => Self::Control,
            0x11 => Self::Data,
            0x12 => Self::DataAck,
            0x13 => Self::Keepalive,
            0x20 => Self::RelayBind,
            0x21 => Self::RelayBindOk,
            0x22 => Self::RelayPeerReady,
            0x23 => Self::RelayData,
            0x24 => Self::RelayKeepalive,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub kind: PacketKind,
    pub session_id: u64,
    pub token: u64,
    pub from: u64,
}

impl Header {
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(UDP_MAGIC);
        out.push(self.kind as u8);
        out.push(0); // flags
        out.extend_from_slice(&0u16.to_be_bytes()); // reserved
        out.extend_from_slice(&self.session_id.to_be_bytes());
        out.extend_from_slice(&self.token.to_be_bytes());
        out.extend_from_slice(&self.from.to_be_bytes());
    }
}

/// Decode and validate the header. Returns `None` for foreign or truncated
/// datagrams so callers can silently ignore random internet noise.
pub fn decode_header(data: &[u8]) -> Option<Header> {
    if data.len() < HEADER_LEN || &data[0..4] != UDP_MAGIC {
        return None;
    }
    let kind = PacketKind::from_u8(data[4])?;
    let session_id = u64::from_be_bytes(data[8..16].try_into().ok()?);
    let token = u64::from_be_bytes(data[16..24].try_into().ok()?);
    let from = u64::from_be_bytes(data[24..32].try_into().ok()?);
    Some(Header {
        kind,
        session_id,
        token,
        from,
    })
}

/// Build a complete datagram with the given header and payload.
pub fn build_packet(
    kind: PacketKind,
    session_id: u64,
    token: u64,
    from: u64,
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    Header {
        kind,
        session_id,
        token,
        from,
    }
    .encode(&mut out);
    out.extend_from_slice(payload);
    out
}

// ---------------------------------------------------------------------------
// Data / ACK payloads
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataPacket<'a> {
    pub transfer_id: u64,
    pub seq: u32,
    pub payload: &'a [u8],
}

/// Encode the payload part of a `Data` packet.
pub fn encode_data_payload(transfer_id: u64, seq: u32, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + data.len());
    out.extend_from_slice(&transfer_id.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(data);
    out
}

/// Decode the payload part of a `Data` packet.
pub fn decode_data_packet(payload: &[u8]) -> Option<DataPacket<'_>> {
    if payload.len() < 12 {
        return None;
    }
    let transfer_id = u64::from_be_bytes(payload[0..8].try_into().ok()?);
    let seq = u32::from_be_bytes(payload[8..12].try_into().ok()?);
    Some(DataPacket {
        transfer_id,
        seq,
        payload: &payload[12..],
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataAck {
    pub transfer_id: u64,
    pub seq: u32,
}

impl DataAck {
    pub fn encode(&self) -> [u8; 12] {
        let mut out = [0u8; 12];
        out[0..8].copy_from_slice(&self.transfer_id.to_be_bytes());
        out[8..12].copy_from_slice(&self.seq.to_be_bytes());
        out
    }

    pub fn decode(payload: &[u8]) -> Option<Self> {
        if payload.len() < 12 {
            return None;
        }
        Some(Self {
            transfer_id: u64::from_be_bytes(payload[0..8].try_into().ok()?),
            seq: u32::from_be_bytes(payload[8..12].try_into().ok()?),
        })
    }
}

/// Encode the payload of a `DataAck` packet.
pub fn decode_data_ack(payload: &[u8]) -> Option<DataAck> {
    DataAck::decode(payload)
}

// ---------------------------------------------------------------------------
// Relay payloads
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayBindOk {
    pub peer_bound: bool,
}

pub fn decode_relay_bind_ok(payload: &[u8]) -> Option<RelayBindOk> {
    Some(RelayBindOk {
        peer_bound: *payload.first()? != 0,
    })
}

/// Wrap a complete inner UHP1 packet for forwarding through the relay.
pub fn build_relay_data(session_id: u64, token: u64, from: u64, inner: &[u8]) -> Vec<u8> {
    build_packet(PacketKind::RelayData, session_id, token, from, inner)
}

/// Extract the inner UHP1 packet from a `RelayData` payload.
pub fn decode_relay_data(payload: &[u8]) -> Option<&[u8]> {
    if payload.len() < HEADER_LEN || &payload[0..4] != UDP_MAGIC {
        return None;
    }
    Some(payload)
}

// ---------------------------------------------------------------------------
// Control messages (JSON inside a Control packet)
// ---------------------------------------------------------------------------

fn batch_one() -> u32 {
    1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ControlMsg {
    /// Sender announces a file. Retransmitted until accepted/rejected.
    FileOffer {
        transfer_id: u64,
        name: String,
        size: u64,
        chunk_size: u32,
        total_chunks: u32,
        /// Lower-case hex BLAKE3 of the whole file.
        hash: String,
        /// 1-based position of this file in a multi-file batch. Missing from
        /// older peers, which are treated as single-file sends.
        #[serde(default = "batch_one")]
        batch_index: u32,
        /// Total files in this batch (`1` for a single file).
        #[serde(default = "batch_one")]
        batch_total: u32,
        /// Chunks per verification segment. Present only on peers that support
        /// incremental segment verification; older receivers ignore it and keep
        /// verifying the whole file once it has been written.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        segment_chunks: Option<u32>,
        /// Number of segments (`ceil(total_chunks / segment_chunks)`, `0` for an
        /// empty file). Must be consistent with `segment_chunks` and
        /// `total_chunks` or the receiver falls back to whole-file verification.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        segment_count: Option<u32>,
        /// Lower-case hex BLAKE3 Merkle root over the per-segment digests. The
        /// individual digests are pulled on demand (see [`ControlMsg::SegmentDigests`]),
        /// so the offer stays small no matter how large the file is.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        segment_root: Option<String>,
    },
    /// Receiver accepts the offer; sender may start streaming chunks.
    FileAccept { transfer_id: u64 },
    /// Receiver declines the offer.
    FileReject { transfer_id: u64, reason: String },
    /// Receiver reports the verification result after all chunks arrived.
    TransferResult {
        transfer_id: u64,
        ok: bool,
        message: String,
    },
    /// Sender confirms it saw the result; receiver stops retransmitting it.
    TransferAck { transfer_id: u64 },
    /// Either side aborts the transfer.
    Cancel { transfer_id: u64, reason: String },
    /// Receiver asks for the digests of segments `[first, first + count)`.
    ///
    /// Sent as soon as a segment's chunks are complete, so verification of that
    /// segment can start while later segments are still being transferred.
    /// Retransmitted by the receiver until the digests arrive.
    SegmentDigestsRequest {
        transfer_id: u64,
        first: u32,
        count: u32,
    },
    /// Sender answers with a contiguous run of per-segment BLAKE3 digests
    /// (lower-case hex), starting at segment `first`.
    SegmentDigests {
        transfer_id: u64,
        first: u32,
        digests: Vec<String>,
    },
    /// Receiver reports segments whose on-disk bytes did not match the digest
    /// and asks the sender to transmit those chunks again. Only the listed
    /// segments are retransmitted; everything already verified is kept.
    SegmentRepair {
        transfer_id: u64,
        segments: Vec<u32>,
    },
}

pub fn encode_control(msg: &ControlMsg) -> Vec<u8> {
    serde_json::to_vec(msg).expect("control messages are always serializable")
}

pub fn decode_control(payload: &[u8]) -> Option<ControlMsg> {
    serde_json::from_slice(payload).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_roundtrip_and_rejects_garbage() {
        let bytes = build_packet(PacketKind::Punch, 7, 99, 1234, &42u64.to_be_bytes());
        let h = decode_header(&bytes).unwrap();
        assert_eq!(h.kind, PacketKind::Punch);
        assert_eq!(h.session_id, 7);
        assert_eq!(h.token, 99);
        assert_eq!(h.from, 1234);
        assert_eq!(&bytes[HEADER_LEN..], &42u64.to_be_bytes());

        assert!(decode_header(b"not a packet at all, definitely long enough").is_none());
        let mut bad = bytes.clone();
        bad[4] = 0xEE;
        assert!(decode_header(&bad).is_none());
        assert!(decode_header(&bytes[..10]).is_none());
    }

    #[test]
    fn data_payload_roundtrip() {
        let payload = encode_data_payload(5, 17, b"hello");
        let pkt = decode_data_packet(&payload).unwrap();
        assert_eq!(pkt.transfer_id, 5);
        assert_eq!(pkt.seq, 17);
        assert_eq!(pkt.payload, b"hello");
        assert!(decode_data_packet(&payload[..8]).is_none());
    }

    #[test]
    fn control_roundtrip() {
        let msg = ControlMsg::FileOffer {
            transfer_id: 1,
            name: "报告 2026.pdf".into(),
            size: 123456,
            chunk_size: 1150,
            total_chunks: 108,
            hash: "abcd".into(),
            batch_index: 2,
            batch_total: 5,
            segment_chunks: Some(1024),
            segment_count: Some(1),
            segment_root: Some("ff".repeat(32)),
        };
        let raw = encode_control(&msg);
        assert_eq!(decode_control(&raw), Some(msg));
        assert!(decode_control(b"{}").is_none());
    }

    #[test]
    fn legacy_offer_without_segment_fields_still_decodes() {
        // An older peer never sends the segment fields; they must default to
        // "no incremental verification" instead of failing to parse.
        let raw = br#"{"type":"file_offer","transfer_id":9,"name":"a.bin","size":10,
            "chunk_size":1150,"total_chunks":1,"hash":"abcd"}"#;
        let msg = decode_control(raw).expect("legacy offer must decode");
        let ControlMsg::FileOffer {
            batch_index,
            batch_total,
            segment_chunks,
            segment_count,
            segment_root,
            ..
        } = msg
        else {
            panic!("expected a file offer");
        };
        assert_eq!((batch_index, batch_total), (1, 1));
        assert!(segment_chunks.is_none());
        assert!(segment_count.is_none());
        assert!(segment_root.is_none());
    }

    #[test]
    fn segment_messages_roundtrip() {
        let req = ControlMsg::SegmentDigestsRequest {
            transfer_id: 7,
            first: 4,
            count: 12,
        };
        assert_eq!(decode_control(&encode_control(&req)), Some(req));

        let digests = ControlMsg::SegmentDigests {
            transfer_id: 7,
            first: 4,
            digests: vec!["ab".repeat(32), "cd".repeat(32)],
        };
        let raw = encode_control(&digests);
        assert_eq!(decode_control(&raw), Some(digests));
        // Must stay well inside one datagram even with a full batch of digests.
        let full = ControlMsg::SegmentDigests {
            transfer_id: u64::MAX,
            first: u32::MAX,
            digests: vec!["ff".repeat(32); crate::MAX_DIGESTS_PER_MSG as usize],
        };
        assert!(
            encode_control(&full).len() + crate::HEADER_LEN * 2 < crate::MAX_DATAGRAM,
            "a full digest batch must fit into one (relayed) datagram"
        );

        let repair = ControlMsg::SegmentRepair {
            transfer_id: 7,
            segments: vec![1, 9, 4000],
        };
        assert_eq!(decode_control(&encode_control(&repair)), Some(repair));
    }
}
