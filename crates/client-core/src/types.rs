//! Public types exchanged between the networking engine and any front-end
//! (the GPUI desktop client, tests, or a future headless CLI).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use punch_proto::{NatConfig, NatReport, NatType, PeerInfo};
use serde::{Deserialize, Serialize};

/// Configuration for one engine instance.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// WebSocket signaling URL, e.g. `ws://127.0.0.1:9000/ws`.
    pub server_url: String,
    /// Base display name; the server's random suffix is appended on connect.
    pub name: String,
    /// Directory where accepted files are stored.
    pub download_dir: PathBuf,
    /// Accept incoming offers without waiting for `Command::AcceptOffer`.
    pub auto_accept: bool,
    pub direct_timeout: Duration,
    pub relay_timeout: Duration,
    pub candidates_timeout: Duration,
    pub offer_timeout: Duration,
    /// Skip direct punching and use the TURN-style relay immediately.
    pub force_relay: bool,
    /// If set, the next hosted room uses this code instead of a random one.
    pub preferred_room: Option<String>,
    /// Extra delay inserted before every background checksum (default: none).
    ///
    /// Test hook: it reproduces "the peer connects while a multi-gigabyte file
    /// is still being hashed" without actually hashing gigabytes.
    pub hash_delay: Duration,
    /// Test hook: damage the first chunk of this segment on the receiving side
    /// so the segment repair path can be exercised end to end.
    pub corrupt_segment: Option<u32>,
}

impl EngineConfig {
    pub fn new(server_url: impl Into<String>, name: impl Into<String>, download_dir: PathBuf) -> Self {
        Self {
            server_url: server_url.into(),
            name: name.into(),
            download_dir,
            auto_accept: false,
            direct_timeout: punch_proto::DIRECT_TIMEOUT,
            relay_timeout: punch_proto::RELAY_TIMEOUT,
            candidates_timeout: Duration::from_secs(5),
            offer_timeout: Duration::from_secs(120),
            force_relay: false,
            preferred_room: None,
            hash_delay: Duration::ZERO,
            corrupt_segment: None,
        }
    }
}

/// Commands accepted by the engine from the UI.
#[derive(Clone, Debug)]
pub enum Command {
    /// Try to connect (again) to the signaling server after a disconnect.
    Reconnect,
    /// Create a room for `path` and send it once a peer connects.
    Host { path: PathBuf },
    /// Create a room and send several files one after another once a peer
    /// connects (a batch). Single-element batches behave like `Host`.
    HostBatch { paths: Vec<PathBuf> },
    /// Join an existing room and receive a file.
    Join { room: String },
    /// Accept a pending incoming offer.
    AcceptOffer { transfer_id: u64 },
    /// Decline a pending incoming offer.
    RejectOffer { transfer_id: u64 },
    /// Accept the pending offer and automatically accept every remaining file
    /// of the same batch without asking again.
    AcceptRest,
    /// Change the directory used for future incoming files.
    SetDownloadDir { dir: PathBuf },
    /// Abort the current outgoing or incoming transfer.
    CancelTransfer,
    /// Leave the current room and reset the session state.
    Leave,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomRole {
    Host,
    Guest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SignalingState {
    Connecting,
    Connected {
        peer_id: u64,
        suffix: String,
        server_url: String,
        nat_config: NatConfig,
    },
    Disconnected {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoomStatus {
    None,
    /// Join request sent, waiting for the server's answer.
    Joining { room: String, create: bool },
    /// Host created the room; waiting for a guest.
    Waiting { room: String },
    /// Both peers are present.
    Paired {
        room: String,
        role: RoomRole,
        peer: PeerInfo,
    },
}

/// Why the connection switched to the TURN-style relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelayReason {
    /// Both peers are behind symmetric NATs.
    SymmetricSymmetric,
    /// One symmetric NAT paired with a restricted / port-restricted NAT.
    SymmetricRestricted,
    /// Direct punching timed out for an otherwise punchable pair.
    PunchTimeout,
    /// The peer switched to the relay, so this side follows.
    PeerFallback,
    /// The user explicitly asked for the relay (`--force-relay`).
    Forced,
}

impl RelayReason {
    pub fn label(self) -> &'static str {
        match self {
            RelayReason::SymmetricSymmetric => crate::i18n::tr(
                "双方均为对称型 NAT，映射端口无法预测",
                "Both peers are behind symmetric NATs; mapped ports are unpredictable",
            ),
            RelayReason::SymmetricRestricted => crate::i18n::tr(
                "对称型 NAT 与限制型 NAT 无法直接打洞",
                "Symmetric NAT with a restricted NAT cannot punch directly",
            ),
            RelayReason::PunchTimeout => crate::i18n::tr(
                "直连打洞超时，自动切换 TURN 中继",
                "Direct hole punching timed out; switching to the TURN relay",
            ),
            RelayReason::PeerFallback => crate::i18n::tr(
                "对端已切换至 TURN 中继，本端同步切换",
                "The peer switched to the TURN relay; following along",
            ),
            RelayReason::Forced => crate::i18n::tr(
                "已按配置强制使用 TURN 中继",
                "TURN relay forced by configuration",
            ),
        }
    }

    pub fn short(self) -> &'static str {
        match self {
            RelayReason::SymmetricSymmetric => crate::i18n::tr("对称型 × 对称型", "Symmetric × Symmetric"),
            RelayReason::SymmetricRestricted => crate::i18n::tr("对称型 × 限制型", "Symmetric × Restricted"),
            RelayReason::PunchTimeout => crate::i18n::tr("打洞超时", "Punch timeout"),
            RelayReason::PeerFallback => crate::i18n::tr("对端回退", "Peer fallback"),
            RelayReason::Forced => crate::i18n::tr("强制中继", "Forced relay"),
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            RelayReason::SymmetricSymmetric => "双方均为对称型 NAT，映射端口无法预测",
            RelayReason::SymmetricRestricted => "对称型 NAT 与限制型 NAT 无法直接打洞",
            RelayReason::PunchTimeout => "直连打洞超时，自动切换 TURN 中继",
            RelayReason::PeerFallback => "对端已切换至 TURN 中继，本端同步切换",
            RelayReason::Forced => "已按配置强制使用 TURN 中继",
        }
    }

    pub fn short_zh(self) -> &'static str {
        match self {
            RelayReason::SymmetricSymmetric => "对称型 × 对称型",
            RelayReason::SymmetricRestricted => "对称型 × 限制型",
            RelayReason::PunchTimeout => "打洞超时",
            RelayReason::PeerFallback => "对端回退",
            RelayReason::Forced => "强制中继",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathMode {
    Direct,
    Relay,
}

impl PathMode {
    pub fn label(self) -> &'static str {
        match self {
            PathMode::Direct => crate::i18n::tr("P2P 直连", "P2P Direct"),
            PathMode::Relay => crate::i18n::tr("TURN 中继", "TURN Relay"),
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            PathMode::Direct => "P2P 直连",
            PathMode::Relay => "TURN 中继",
        }
    }
}

/// Connection / NAT traversal phase. The UI maps these to badges and steps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionPhase {
    Idle,
    WaitingForPeer { room: String },
    ExchangingCandidates,
    Punching,
    DirectConnected {
        local_addr: SocketAddr,
        peer_addr: SocketAddr,
        rtt_ms: Option<u64>,
    },
    /// Relay allocation requested from the signaling server.
    RelayRequested { reason: RelayReason },
    /// Relay allocated; binding our endpoint with the relay.
    RelayConnecting {
        relay_addr: SocketAddr,
        reason: RelayReason,
    },
    /// Both peers are bound through the relay; traffic goes through it.
    RelayConnected {
        relay_addr: SocketAddr,
        reason: RelayReason,
    },
}

impl ConnectionPhase {
    pub fn is_connected(&self) -> bool {
        matches!(
            self,
            ConnectionPhase::DirectConnected { .. } | ConnectionPhase::RelayConnected { .. }
        )
    }

    pub fn path(&self) -> Option<PathMode> {
        match self {
            ConnectionPhase::DirectConnected { .. } => Some(PathMode::Direct),
            ConnectionPhase::RelayConnected { .. } => Some(PathMode::Relay),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Send,
    Receive,
}

impl Direction {
    pub fn label(self) -> &'static str {
        match self {
            Direction::Send => crate::i18n::tr("发送", "Send"),
            Direction::Receive => crate::i18n::tr("接收", "Receive"),
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            Direction::Send => "发送",
            Direction::Receive => "接收",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferState {
    /// Hashing the file before announcing it.
    Preparing,
    /// Waiting for the peer / connection.
    WaitingForPeer,
    /// Offer sent (sender) or received (receiver) and waiting for a decision.
    WaitingAccept,
    Sending,
    Receiving,
    /// All bytes arrived / were acknowledged; checking BLAKE3.
    Verifying,
    Completed,
    Rejected,
    Failed,
    Canceled,
}

impl TransferState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TransferState::Completed
                | TransferState::Rejected
                | TransferState::Failed
                | TransferState::Canceled
        )
    }

    pub fn is_active(self) -> bool {
        matches!(
            self,
            TransferState::Preparing
                | TransferState::WaitingForPeer
                | TransferState::WaitingAccept
                | TransferState::Sending
                | TransferState::Receiving
                | TransferState::Verifying
        )
    }

    pub fn label(self) -> &'static str {
        use crate::i18n::tr;
        match self {
            TransferState::Preparing => tr("计算校验和", "Hashing"),
            TransferState::WaitingForPeer => tr("等待对端", "Waiting for peer"),
            TransferState::WaitingAccept => tr("等待确认", "Waiting for approval"),
            TransferState::Sending => tr("发送中", "Sending"),
            TransferState::Receiving => tr("接收中", "Receiving"),
            TransferState::Verifying => tr("校验文件", "Verifying"),
            TransferState::Completed => tr("传输完成", "Completed"),
            TransferState::Rejected => tr("已拒绝", "Rejected"),
            TransferState::Failed => tr("传输失败", "Failed"),
            TransferState::Canceled => tr("已取消", "Canceled"),
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            TransferState::Preparing => "计算校验和",
            TransferState::WaitingForPeer => "等待对端",
            TransferState::WaitingAccept => "等待确认",
            TransferState::Sending => "发送中",
            TransferState::Receiving => "接收中",
            TransferState::Verifying => "校验文件",
            TransferState::Completed => "传输完成",
            TransferState::Rejected => "已拒绝",
            TransferState::Failed => "传输失败",
            TransferState::Canceled => "已取消",
        }
    }
}

/// Snapshot of the current (or most recent) transfer, emitted on every change.
#[derive(Clone, Debug)]
pub struct TransferSnapshot {
    pub transfer_id: u64,
    pub direction: Direction,
    pub state: TransferState,
    pub file_name: String,
    pub total_bytes: u64,
    pub bytes_done: u64,
    pub speed_bps: f64,
    pub eta_secs: Option<u64>,
    pub path: Option<PathMode>,
    /// Local save path for received files.
    pub saved_to: Option<PathBuf>,
    /// Free-form status line shown under the progress bar.
    pub message: Option<String>,
    /// 1-based position of this file inside the current batch (1 for single sends).
    pub batch_index: u32,
    /// Total files in the current batch (1 for single sends).
    pub batch_total: u32,
}

impl TransferSnapshot {
    pub fn fraction(&self) -> f32 {
        if self.total_bytes == 0 {
            if self.state == TransferState::Completed {
                1.0
            } else {
                0.0
            }
        } else {
            (self.bytes_done as f64 / self.total_bytes as f64).clamp(0.0, 1.0) as f32
        }
    }
}

/// Completed (or failed) transfer appended to the in-session history.
#[derive(Clone, Debug)]
pub struct TransferRecord {
    pub transfer_id: u64,
    pub file_name: String,
    pub total_bytes: u64,
    pub direction: Direction,
    pub state: TransferState,
    pub path: Option<PathMode>,
    pub peer_name: String,
    pub saved_to: Option<PathBuf>,
    pub detail: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Success,
    Warn,
    Error,
}

#[derive(Clone, Debug)]
pub enum CoreEvent {
    Signaling(SignalingState),
    NatDetected(NatReport),
    Room(RoomStatus),
    Phase(ConnectionPhase),
    Transfer(TransferSnapshot),
    History(TransferRecord),
    Log { level: LogLevel, message: String },
    Error { message: String },
}

/// Helper for front-ends that want a compact description of a NAT type.
pub fn nat_summary(nat: NatType) -> String {
    format!("{} ({})", nat.label_zh(), nat.label_en())
}
