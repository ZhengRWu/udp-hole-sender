//! Shared wire protocol for the UDP hole-punching file transfer tool.
//!
//! Everything in this crate is transport agnostic: the signaling server, the
//! desktop client and the integration tests all speak these types.

pub mod nat;
pub mod packet;
pub mod signal;
pub mod stun;

pub use nat::{NatConfig, NatType};
pub use packet::{
    ControlMsg, DataAck, DataPacket, Header, PacketKind, RelayBindOk, build_packet,
    build_relay_data, decode_control, decode_data_ack, decode_data_packet, decode_header,
    decode_relay_bind_ok, decode_relay_data, encode_control, encode_data_payload,
};
pub use signal::{
    ClientMsg, PeerInfo, ServerMsg, SignalPayload, is_valid_room_code, normalize_room_code,
};
pub use stun::{
    FilteringBehavior, MappingBehavior, NatReport, ProbeMode, ProbeRequest, ProbeResponse,
};

/// Default application payload per UDP datagram. Kept below the common
/// 1280-byte IPv6 / 1500-byte Ethernet MTU after IP + UDP + our headers.
pub const CHUNK_SIZE: u32 = 1150;

/// Hard cap for a single datagram handled by the server / client.
pub const MAX_DATAGRAM: usize = 2048;

/// Sliding-window size (in chunks) used by the file sender.
pub const WINDOW_SIZE: usize = 128;

/// Maximum number of chunks in one file accepted by both sender and receiver.
/// At `CHUNK_SIZE` 1150 this is about 107 GiB (114.9 GB).
pub const MAX_CHUNKS: u32 = 100_000_000;

/// Chunks per verification segment.
///
/// A segment is the unit of incremental integrity checking: as soon as all of
/// its chunks arrived, the receiver hashes exactly that byte range and compares
/// it with the digest the sender published, so a corrupted region is detected
/// (and repaired) while the rest of the file is still in flight instead of
/// after the last chunk. 1024 chunks × 1150 B is about 1.18 MB — small enough
/// to stay in the page cache right after it was written, large enough that the
/// per-segment overhead stays negligible.
pub const SEGMENT_CHUNKS: u32 = 1024;

/// Maximum per-segment digests carried by a single `SegmentDigests` message.
/// 12 × 64 hex chars plus JSON framing stays far below `MAX_DATAGRAM`, even
/// after the 32-byte UHP1 header and the extra 32-byte relay wrapper.
pub const MAX_DIGESTS_PER_MSG: u32 = 12;

/// Maximum segment indices carried by a single `SegmentRepair` message.
pub const MAX_REPAIR_SEGMENTS_PER_MSG: usize = 64;

/// How often a segment may fail verification before the transfer is failed.
/// Retransmitting over UDP is cheap, but a segment that keeps failing points
/// at something the receiver cannot fix (bad disk, hostile peer).
pub const MAX_SEGMENT_REPAIRS: u32 = 3;

/// How long peers try direct punching before falling back to the relay.
pub const DIRECT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(4500);

/// How long peers wait for the relay to pair them once allocated.
pub const RELAY_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(8000);

/// Fixed header size of a UHP1 packet:
/// magic(4) + kind(1) + flags(1) + reserved(2) + session(8) + token(8) + from(8).
pub const HEADER_LEN: usize = 32;
