//! The networking engine: a single async task drives signaling, NAT traversal
//! and file transfer with `tokio::select!`. Front-ends talk to it through
//! [`Command`] and receive [`CoreEvent`]s over a std channel.

use std::collections::{HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use punch_proto::{
    build_packet, build_relay_data, decode_control, decode_data_ack, decode_data_packet,
    decode_header, decode_relay_bind_ok, decode_relay_data, encode_control, encode_data_payload,
    ClientMsg, ControlMsg, DataAck, NatType, PacketKind, PeerInfo, ServerMsg,
    SignalPayload, CHUNK_SIZE, HEADER_LEN, MAX_CHUNKS, MAX_DIGESTS_PER_MSG,
    MAX_REPAIR_SEGMENTS_PER_MSG, MAX_SEGMENT_REPAIRS, RELAY_TIMEOUT, SEGMENT_CHUNKS,
    normalize_room_code,
};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::io::UdpIo;
use crate::i18n;
use crate::{t, tf};
use crate::nat::{refresh_public_addr, run_nat_probe};
use crate::transfer::{
    Incoming, IncomingStage, Outgoing, RecvTick, SegmentPlan, SendStage, SendTick,
    discard_incoming, verify_file, verify_segment,
};
use crate::types::*;
use crate::util::{
    FileDigest, HashCache, chunk_len, digest_file_cached, digest_from_hex, digest_to_hex,
    format_bytes, generate_room_code,
};

/// Upper bound on files selected in one send batch.
const MAX_BATCH_FILES: usize = 256;

/// How many segment verification jobs may run at the same time. Each job
/// hashes ~1 MB, so a handful is enough to keep every core busy without
/// starving the socket receive loop.
const MAX_CONCURRENT_SEGMENT_JOBS: usize = 4;

/// Segments covered by one `SegmentDigestsRequest`. The sender answers with
/// several `SegmentDigests` messages of `MAX_DIGESTS_PER_MSG` digests each, so
/// a wide window keeps digest pulls far ahead of the data even for files with
/// thousands of segments.
const DIGEST_REQUEST_WINDOW: u32 = MAX_DIGESTS_PER_MSG * 8;

/// How long the receiver waits before asking for missing segment digests again.
/// Control messages are sent once over UDP, so they are repeated; the window
/// above makes this frequent enough to never fall behind a fast transfer.
const DIGEST_REQUEST_INTERVAL: Duration = Duration::from_millis(200);

/// How long the receiver waits before asking for a segment repair again.
const REPAIR_REQUEST_INTERVAL: Duration = Duration::from_millis(700);

/// Interval between signaling heartbeats (WebSocket protocol-level Ping).
///
/// The signaling WebSocket is idle while a peer waits in a room, and a
/// multi-gigabyte checksum can keep the engine busy for minutes. Without
/// traffic an idle TCP connection is reaped by NATs and cloud gateways, which
/// shows up as `os error 10054` right when the room is finally created. A
/// protocol-level Ping is used on purpose: every WebSocket server (including
/// older `punchd` builds) answers it automatically, so the link stays warm in
/// both directions no matter which server version is deployed.
const SIGNALING_PING_INTERVAL: Duration = Duration::from_secs(15);

/// Payload of the heartbeat Ping frames.
const PING_PAYLOAD: &[u8] = b"punch";

/// A signaling link is considered dead when the server stops answering the
/// heartbeat for this long (only enforced once a pong was seen, so a server
/// that never answers is not disconnected by mistake).
const SIGNALING_PONG_TIMEOUT: Duration = Duration::from_secs(50);

/// Delay before the first automatic reconnect attempt.
const RECONNECT_BACKOFF_MIN: Duration = Duration::from_millis(500);

/// Upper bound for the exponential reconnect backoff.
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(10);

/// A file that is being checksummed in the background.
#[derive(Clone, Debug)]
struct PrepareTarget {
    transfer_id: u64,
    path: PathBuf,
    name: String,
    size: u64,
    total_chunks: u32,
    chunk_size: u32,
    batch_index: u32,
    batch_total: u32,
    /// What the engine does once the digest is ready.
    purpose: PreparePurpose,
}

/// Result of a background checksum / verification job.
///
/// Both jobs run outside the engine's event loop: a multi-gigabyte file can
/// take minutes to digest, and blocking the loop would freeze the signaling
/// connection (and the NAT keepalive) for that whole time.
enum PrepareOutcome {
    /// The digest of an outgoing file is ready.
    Hashed {
        target: PrepareTarget,
        digest: Result<FileDigest, String>,
    },
    /// The verification of a received file is done.
    Verified {
        transfer_id: u64,
        result: Result<(bool, String), String>,
    },
    /// One segment of a received file was hashed and compared with the digest
    /// the sender published.
    SegmentVerified {
        transfer_id: u64,
        segment: u32,
        result: Result<bool, String>,
    },
}

/// What to do once the digest of a prepared file is ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PreparePurpose {
    /// First file of a host batch. The room was already requested when the
    /// batch started; once the digest is ready the file either waits for a
    /// peer or is offered to one that connected in the meantime.
    CreateRoom,
    /// Following file of a batch: offer it to the already paired peer.
    OfferToPeer,
}

/// Engine handle. Dropping it stops the background runtime thread.
pub struct Engine {
    cmd_tx: Option<mpsc::UnboundedSender<Command>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Engine {
    /// Start the engine with a real UDP socket. Auto-connects to the signaling server.
    pub fn start(config: EngineConfig, events: std_mpsc::Sender<CoreEvent>) -> Self {
        Self::spawn_inner(config, events, TransportSpec::Real)
    }

    /// Start the engine on a caller-provided datagram transport (used by the
    /// NAT matrix tests to emulate NAT devices).
    pub fn start_with_io(config: EngineConfig, events: std_mpsc::Sender<CoreEvent>, io: UdpIo) -> Self {
        Self::spawn_inner(config, events, TransportSpec::Virtual(Some(io)))
    }

    fn spawn_inner(config: EngineConfig, events: std_mpsc::Sender<CoreEvent>, spec: TransportSpec) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        // A weak clone lets the outer loop replay commands that were issued
        // while the signaling link was down. It must be weak: the engine loop
        // only stops once every strong sender is gone, i.e. once the public
        // [`Engine`] handle is dropped.
        let replay_tx = cmd_tx.downgrade();
        let thread = std::thread::Builder::new()
            .name("punch-core".into())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = events.send(CoreEvent::Error {
                            message: tf!(
                                "无法创建网络运行时：{e}",
                                "Failed to create network runtime: {e}"
                            ),
                        });
                        return;
                    }
                };
                rt.block_on(engine_outer(config, Events(events), cmd_rx, spec, replay_tx));
            })
            .expect("failed to spawn engine thread");
        Self {
            cmd_tx: Some(cmd_tx),
            thread: Some(thread),
        }
    }

    /// Queue a command. Returns false if the engine thread has stopped.
    pub fn send(&self, cmd: Command) -> bool {
        self.cmd_tx.as_ref().is_some_and(|tx| tx.send(cmd).is_ok())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Close the command channel first so the engine loop can notice and exit.
        self.cmd_tx.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

enum TransportSpec {
    Real,
    Virtual(Option<UdpIo>),
}

#[derive(Clone)]
struct Events(std_mpsc::Sender<CoreEvent>);

impl Events {
    fn emit(&self, event: CoreEvent) {
        let _ = self.0.send(event);
    }

    fn log(&self, level: LogLevel, message: impl Into<String>) {
        let message = message.into();
        tracing::debug!("{message}");
        self.emit(CoreEvent::Log { level, message });
    }

    fn error(&self, message: impl Into<String>) {
        let message = message.into();
        self.emit(CoreEvent::Error {
            message: message.clone(),
        });
        self.log(LogLevel::Error, message);
    }
}

enum SessionExit {
    Shutdown,
    Disconnected {
        reason: String,
        /// What the engine should restore once the connection is back.
        resume: Resume,
    },
}

/// What a reconnect has to restore.
#[derive(Default)]
enum Resume {
    /// Nothing to restore; just reconnect.
    #[default]
    None,
    /// The peer was a host with a batch queued; re-create the room and
    /// re-offer the files.
    Host {
        paths: Vec<PathBuf>,
        room: Option<String>,
    },
}

async fn engine_outer(
    mut config: EngineConfig,
    events: Events,
    mut cmd_rx: mpsc::UnboundedReceiver<Command>,
    mut spec: TransportSpec,
    replay_tx: mpsc::WeakUnboundedSender<Command>,
) {
    // Digests are cached across reconnects: re-sending a multi-gigabyte file
    // after a network hiccup must not recompute its BLAKE3 hash.
    let hash_cache = HashCache::new();
    // Commands issued while the signaling link is down are replayed once the
    // connection is back, so a click is never silently lost.
    let mut deferred: Vec<Command> = Vec::new();
    let mut resume = Resume::None;
    let mut backoff = RECONNECT_BACKOFF_MIN;

    loop {
        events.emit(CoreEvent::Signaling(SignalingState::Connecting));
        let outcome = run_session(
            &mut config,
            &events,
            &mut cmd_rx,
            &mut spec,
            &hash_cache,
            &mut resume,
        )
        .await;
        match outcome {
            SessionExit::Shutdown => break,
            SessionExit::Disconnected { reason, resume: next } => {
                resume = next;
                events.emit(CoreEvent::Room(RoomStatus::None));
                events.emit(CoreEvent::Phase(ConnectionPhase::Idle));
                events.emit(CoreEvent::Signaling(SignalingState::Disconnected {
                    reason: reason.clone(),
                }));
                events.log(
                    LogLevel::Warn,
                    tf!("信令连接已断开：{reason}", "Signaling disconnected: {reason}"),
                );

                // Reconnect automatically with an exponential backoff. The
                // user can still trigger an immediate retry, and commands that
                // arrive meanwhile are queued for after the reconnect.
                loop {
                    tokio::select! {
                        cmd = cmd_rx.recv() => {
                            match cmd {
                                None => return,
                                Some(Command::Reconnect) => {
                                    backoff = RECONNECT_BACKOFF_MIN;
                                    break;
                                }
                                Some(Command::SetDownloadDir { dir }) => config.download_dir = dir,
                                Some(other) => deferred.push(other),
                            }
                        }
                        _ = tokio::time::sleep(backoff) => break,
                    }
                }
                backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
            }
        }

        // Replay the commands that were issued while the link was down.
        for cmd in deferred.drain(..) {
            // The engine handle was dropped meanwhile: nothing to replay for.
            if let Some(tx) = replay_tx.upgrade() {
                let _ = tx.send(cmd);
            }
        }
    }
}

type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;
type WsStream = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

async fn run_session(
    config: &mut EngineConfig,
    events: &Events,
    cmd_rx: &mut mpsc::UnboundedReceiver<Command>,
    spec: &mut TransportSpec,
    hash_cache: &HashCache,
    resume: &mut Resume,
) -> SessionExit {
    let mut io = match spec {
        TransportSpec::Real => match UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await {
            Ok(sock) => UdpIo::Socket(Arc::new(sock)),
            Err(e) => {
                return SessionExit::Disconnected {
                    reason: tf!(
                        "绑定本地 UDP 端口失败：{e}",
                        "Failed to bind local UDP port: {e}"
                    ),
                    resume: Resume::None,
                };
            }
        },
        TransportSpec::Virtual(slot) => match slot.take() {
            Some(io) => io,
            None => {
                return SessionExit::Disconnected {
                    reason: t!("虚拟 UDP 传输已关闭", "Virtual UDP transport closed").into(),
                    resume: Resume::None,
                };
            }
        },
    };

    let ws = match tokio::time::timeout(Duration::from_secs(6), connect_async(&config.server_url)).await {
        Ok(Ok((ws, _resp))) => ws,
        Ok(Err(e)) => {
            return SessionExit::Disconnected {
                reason: tf!(
                    "无法连接信令服务器 {}：{e}",
                    "Cannot connect to signaling server {}: {e}",
                    config.server_url
                ),
                resume: Resume::None,
            };
        }
        Err(_) => {
            return SessionExit::Disconnected {
                reason: tf!(
                    "连接信令服务器 {} 超时",
                    "Timed out connecting to signaling server {}",
                    config.server_url
                ),
                resume: Resume::None,
            };
        }
    };
    let (ws_tx, mut ws_rx) = ws.split();

    // Wait for Welcome (carries our peer id and the NAT probe configuration).
    let welcome = loop {
        match tokio::time::timeout(Duration::from_secs(5), ws_rx.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(ServerMsg::Welcome {
                    peer_id,
                    nat_config,
                    suffix,
                }) = serde_json::from_str::<ServerMsg>(text.as_str())
                {
                    break (peer_id, nat_config, suffix);
                }
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                return SessionExit::Disconnected {
                    reason: t!(
                        "信令服务器在握手阶段关闭了连接",
                        "Signaling server closed the connection during handshake"
                    )
                    .into(),
                    resume: Resume::None,
                };
            }
            Ok(Some(Err(e))) => {
                return SessionExit::Disconnected {
                    reason: tf!("信令连接错误：{e}", "Signaling connection error: {e}"),
                    resume: Resume::None,
                };
            }
            Ok(Some(Ok(_))) => {}
            Err(_) => {
                return SessionExit::Disconnected {
                    reason: t!(
                        "等待信令服务器欢迎消息超时",
                        "Timed out waiting for the signaling server welcome message"
                    )
                    .into(),
                    resume: Resume::None,
                };
            }
        }
    };
    let (peer_id, nat_config, suffix) = welcome;

    let base = config.name.trim();
    let name = if base.is_empty() {
        tf!("节点-{suffix}", "Node-{suffix}")
    } else {
        format!("{base}-{suffix}")
    };

    events.emit(CoreEvent::Signaling(SignalingState::Connected {
        peer_id,
        suffix,
        server_url: config.server_url.clone(),
        nat_config: nat_config.clone(),
    }));
    events.log(
        LogLevel::Info,
        tf!(
            "已连接信令服务器 {}",
            "Connected to signaling server {}",
            config.server_url
        ),
    );

    // NAT discovery on the same UDP socket that will be used for punching.
    let report = match tokio::time::timeout(Duration::from_secs(20), run_nat_probe(&mut io, &nat_config)).await {
        Ok(Ok(report)) => report,
        Ok(Err(e)) => {
            return SessionExit::Disconnected {
                reason: e,
                resume: Resume::None,
            };
        }
        Err(_) => {
            return SessionExit::Disconnected {
                reason: t!("NAT 类型探测超时", "NAT type detection timed out").into(),
                resume: Resume::None,
            };
        }
    };
    events.log(
        LogLevel::Success,
        tf!(
            "NAT 检测完成：{}（{} / {}），公网映射 {}",
            "NAT detection complete: {} ({} / {}), public mapping {}",
            i18n::nat_label(report.nat),
            i18n::mapping_label(report.mapping),
            i18n::filtering_label(report.filtering),
            report.public_addr
        ),
    );
    events.emit(CoreEvent::NatDetected(report.clone()));

    let local_addr = io.local_addr();
    let (bg_tx, bg_rx) = mpsc::unbounded_channel();
    let mut session = Session {
        config,
        events: events.clone(),
        peer_id,
        name,
        nat: report.nat,
        nat_config,
        public_addr: report.public_addr,
        local_addr,
        started_at: Instant::now(),
        io,
        ws_tx,
        ws_rx,

        room: None,
        role: None,
        peer: None,
        session_id: 0,
        token: 0,
        peer_nat: None,
        peer_candidates: Vec::new(),

        phase: ConnectionPhase::Idle,
        path: None,
        peer_addr: None,
        relay_reason: None,
        direct_deadline: None,
        candidates_deadline: None,
        last_punch_at: None,
        relay_req_deadline: None,
        last_relay_req_at: None,
        relay_alloc: None,
        relay_bind_deadline: None,
        last_relay_bind_at: None,
        relay_wait_logged: false,
        last_keepalive_at: None,

        outgoing: None,
        incoming: None,
        batch_queue: VecDeque::new(),
        batch_total: 0,
        batch_done: 0,
        accept_rest: false,
        fatal: None,
        room_retried: false,
        rejected_offers: HashSet::new(),
        corrupted_once: false,

        bg_tx,
        bg_rx,
        pending_prepare: None,
        hash_cache: hash_cache.clone(),
        last_ping_at: Instant::now(),
        last_pong_at: Instant::now(),
        pong_seen: false,
    };
    // A pending send batch survives the reconnect: the files are hashed again
    // (from the digest cache, so it is instant) and offered once a peer joins.
    if let Resume::Host { paths, room } = std::mem::replace(resume, Resume::None) {
        session.resume_host_batch(paths, room).await;
    }
    session.run(cmd_rx).await
}

#[derive(Clone, Copy)]
struct RelayAlloc {
    relay_addr: SocketAddr,
    session_id: u64,
    token: u64,
}

struct Session<'a> {
    config: &'a mut EngineConfig,
    events: Events,
    peer_id: u64,
    name: String,
    nat: NatType,
    nat_config: punch_proto::NatConfig,
    public_addr: SocketAddr,
    local_addr: SocketAddr,
    started_at: Instant,
    io: UdpIo,
    ws_tx: WsSink,
    ws_rx: WsStream,

    room: Option<String>,
    role: Option<RoomRole>,
    peer: Option<PeerInfo>,
    session_id: u64,
    token: u64,
    peer_nat: Option<NatType>,
    peer_candidates: Vec<SocketAddr>,

    phase: ConnectionPhase,
    path: Option<PathMode>,
    peer_addr: Option<SocketAddr>,
    relay_reason: Option<RelayReason>,
    direct_deadline: Option<Instant>,
    candidates_deadline: Option<Instant>,
    last_punch_at: Option<Instant>,
    relay_req_deadline: Option<Instant>,
    last_relay_req_at: Option<Instant>,
    relay_alloc: Option<RelayAlloc>,
    relay_bind_deadline: Option<Instant>,
    last_relay_bind_at: Option<Instant>,
    relay_wait_logged: bool,
    last_keepalive_at: Option<Instant>,

    outgoing: Option<Outgoing>,
    incoming: Option<Incoming>,
    /// Files of the active send batch that still wait to be sent (the current
    /// file lives in `outgoing`, not in the queue).
    batch_queue: VecDeque<PathBuf>,
    /// Total files in the active send batch (0 when no batch is active).
    batch_total: u32,
    /// Files of the active batch already finished (completed, rejected or
    /// skipped because they could not be read/hashed).
    batch_done: u32,
    /// Receiver-side preference: accept every remaining file of the current
    /// batch without asking again.
    accept_rest: bool,
    fatal: Option<String>,
    /// Set once a host batch switched to a fresh room code because the server
    /// still held the previous room (see [`Session::rejoin_with_new_room`]).
    room_retried: bool,
    /// Transfer ids of file offers the user rejected. The sender re-offers every
    /// 500 ms until the rejection reaches it, so a stale duplicate of a rejected
    /// offer can still arrive; it must not reappear as a new request.
    rejected_offers: HashSet<u64>,
    /// Test hook bookkeeping: the injected corruption happens at most once.
    corrupted_once: bool,

    /// Sender for the results of background checksum / verification jobs.
    bg_tx: mpsc::UnboundedSender<PrepareOutcome>,
    /// Receiver polled by the event loop; keeps it responsive while a
    /// multi-gigabyte file is being hashed.
    bg_rx: mpsc::UnboundedReceiver<PrepareOutcome>,
    /// The file whose checksum is currently computed in the background.
    pending_prepare: Option<PrepareTarget>,
    /// Digests of already hashed files, shared across reconnects.
    hash_cache: HashCache,
    /// Last time a signaling heartbeat was sent.
    last_ping_at: Instant,
    /// Last time the server answered a heartbeat.
    last_pong_at: Instant,
    /// Whether the server ever answered a heartbeat. Servers that do not
    /// implement it are tolerated instead of being disconnected.
    pong_seen: bool,
}

// ---------------------------------------------------------------------------
// Pure helpers producing snapshots / history records
// ---------------------------------------------------------------------------

fn send_snapshot(
    out: &Outgoing,
    state: TransferState,
    bytes_done: u64,
    speed_bps: f64,
    path: Option<PathMode>,
    message: Option<String>,
) -> TransferSnapshot {
    let eta_secs = if speed_bps > 1.0 && bytes_done < out.size {
        Some(((out.size - bytes_done) as f64 / speed_bps).ceil() as u64)
    } else {
        None
    };
    TransferSnapshot {
        transfer_id: out.transfer_id,
        direction: Direction::Send,
        state,
        file_name: out.name.clone(),
        total_bytes: out.size,
        bytes_done,
        speed_bps,
        eta_secs,
        path,
        saved_to: None,
        message,
        batch_index: out.batch_index,
        batch_total: out.batch_total,
    }
}

fn recv_snapshot(
    inc: &Incoming,
    state: TransferState,
    bytes_done: u64,
    speed_bps: f64,
    path: Option<PathMode>,
    saved_to: Option<PathBuf>,
    message: Option<String>,
) -> TransferSnapshot {
    let eta_secs = if speed_bps > 1.0 && bytes_done < inc.size {
        Some(((inc.size - bytes_done) as f64 / speed_bps).ceil() as u64)
    } else {
        None
    };
    TransferSnapshot {
        transfer_id: inc.transfer_id,
        direction: Direction::Receive,
        state,
        file_name: inc.name.clone(),
        total_bytes: inc.size,
        bytes_done,
        speed_bps,
        eta_secs,
        path,
        saved_to,
        message,
        batch_index: inc.batch_index,
        batch_total: inc.batch_total,
    }
}

fn send_history(
    out: &Outgoing,
    state: TransferState,
    path: Option<PathMode>,
    peer_name: &str,
    detail: Option<String>,
) -> TransferRecord {
    TransferRecord {
        transfer_id: out.transfer_id,
        file_name: out.name.clone(),
        total_bytes: out.size,
        direction: Direction::Send,
        state,
        path,
        peer_name: peer_name.to_string(),
        saved_to: None,
        detail,
    }
}

fn recv_history(
    inc: &Incoming,
    state: TransferState,
    path: Option<PathMode>,
    peer_name: &str,
    saved_to: Option<PathBuf>,
    detail: Option<String>,
) -> TransferRecord {
    TransferRecord {
        transfer_id: inc.transfer_id,
        file_name: inc.name.clone(),
        total_bytes: inc.size,
        direction: Direction::Receive,
        state,
        path,
        peer_name: peer_name.to_string(),
        saved_to,
        detail,
    }
}

/// How long the sender waits for the receiver's BLAKE3 verdict after all
/// chunks were acknowledged. Verification reads the whole file back and hashes
/// it, so allow generous time proportional to the file size (20 s base + an
/// allowance at ~50 MB/s) instead of a fixed 20 s that fails for huge files on
/// slow disks.
fn verify_timeout(size: u64) -> Duration {
    let hashing = Duration::from_secs_f64(size as f64 / (50.0 * 1024.0 * 1024.0));
    Duration::from_secs(20).saturating_add(hashing)
}

fn random_nonzero() -> u64 {
    loop {
        let v = rand::random::<u64>();
        if v != 0 {
            return v;
        }
    }
}

/// Best-effort primary LAN IPv4 (via the routing table, no packets are sent).
fn detect_local_ipv4() -> Option<IpAddr> {
    let sock = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    sock.connect((Ipv4Addr::new(8, 8, 8, 8), 80)).ok()?;
    sock.local_addr().ok().map(|a| a.ip())
}

impl<'a> Session<'a> {
    fn log(&self, level: LogLevel, message: impl Into<String>) {
        self.events.log(level, message);
    }

    fn error(&self, message: impl Into<String>) {
        self.events.error(message);
    }

    fn set_phase(&mut self, phase: ConnectionPhase) {
        self.phase = phase.clone();
        self.events.emit(CoreEvent::Phase(phase));
    }

    fn peer_name(&self) -> String {
        self.peer
            .as_ref()
            .map(|p| p.name.clone())
            .unwrap_or_else(|| t!("对端", "Peer").to_string())
    }

    /// Send a signaling message. Returns `false` when the socket is gone.
    async fn ws_send(&mut self, msg: &ClientMsg) -> bool {
        match serde_json::to_string(msg) {
            Ok(text) => {
                if let Err(e) = self.ws_tx.send(Message::Text(text.into())).await {
                    self.fatal = Some(tf!(
                        "发送信令消息失败：{e}",
                        "Failed to send signaling message: {e}"
                    ));
                    return false;
                }
                true
            }
            Err(e) => {
                self.fatal = Some(tf!(
                    "编码信令消息失败：{e}",
                    "Failed to encode signaling message: {e}"
                ));
                false
            }
        }
    }

    async fn run(mut self, cmd_rx: &mut mpsc::UnboundedReceiver<Command>) -> SessionExit {
        let mut ticker = tokio::time::interval(Duration::from_millis(20));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut udp_buf = vec![0u8; 4096];

        loop {
            tokio::select! {
                cmd = cmd_rx.recv() => {
                    match cmd {
                        None => return SessionExit::Shutdown,
                        Some(cmd) => self.handle_command(cmd).await,
                    }
                }
                ws = self.ws_rx.next() => {
                    match ws {
                        Some(Ok(Message::Text(text))) => {
                            match serde_json::from_str::<ServerMsg>(text.as_str()) {
                                Ok(msg) => self.handle_server_msg(msg).await,
                                Err(e) => tracing::debug!(error = %e, "unparsed signaling frame"),
                            }
                        }
                        // Answered by the WebSocket layer of any server: proof that
                        // the link is alive in both directions.
                        Some(Ok(Message::Pong(_))) => {
                            self.last_pong_at = Instant::now();
                            self.pong_seen = true;
                        }
                        // The peer (or a proxy in between) probes the link. Answer
                        // it so the connection is not reaped by an idle timer.
                        Some(Ok(Message::Ping(data))) => {
                            if let Err(e) = self.ws_tx.send(Message::Pong(data)).await {
                                self.fatal = Some(tf!(
                                    "回复信令心跳失败：{e}",
                                    "Failed to answer signaling heartbeat: {e}"
                                ));
                            }
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            self.fatal = Some(
                                t!(
                                    "信令服务器关闭了连接",
                                    "Signaling server closed the connection"
                                )
                                .into(),
                            );
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            self.fatal = Some(tf!(
                                "信令连接错误：{e}",
                                "Signaling connection error: {e}"
                            ))
                        }
                    }
                }
                udp = self.io.recv_from(&mut udp_buf) => {
                    match udp {
                        Ok((n, src)) => {
                            let data = udp_buf[..n].to_vec();
                            self.handle_datagram(&data, src).await;
                        }
                        Err(e) => {
                            // On Windows a UDP socket that sent to a closed port (ICMP port
                            // unreachable) reports WSAECONNRESET on the next recv_from. That is
                            // normal while probing candidates, so only a closed virtual link is fatal.
                            if e.kind() == std::io::ErrorKind::NotConnected {
                                self.fatal = Some(tf!(
                                    "本地 UDP 传输已关闭：{e}",
                                    "Local UDP transport closed: {e}"
                                ));
                            } else {
                                tracing::debug!(error = %e, "ignoring transient UDP receive error");
                            }
                        }
                    }
                }
                // Results of background checksum / verification jobs. Handling
                // them here keeps the event loop responsive while a huge file is
                // being digested.
                Some(job) = self.bg_rx.recv() => {
                    self.handle_prepare_outcome(job).await;
                }
                _ = ticker.tick() => self.tick().await,
            }

            if let Some(reason) = self.fatal.take() {
                self.on_disconnect(&reason).await;
                return SessionExit::Disconnected {
                    reason,
                    resume: self.resume_state(),
                };
            }
        }
    }

    /// Snapshot of the work that must survive a signaling reconnect.
    ///
    /// Only a pending send batch is restored: the peer that receives the
    /// offer has to accept it again anyway, because the connection it used for
    /// the transfer died with the signaling session.
    fn resume_state(&self) -> Resume {
        if self.role != Some(RoomRole::Host) {
            return Resume::None;
        }
        let mut paths = Vec::new();
        // The file that is currently being hashed, then the queued ones.
        if let Some(pending) = &self.pending_prepare {
            paths.push(pending.path.clone());
        }
        if let Some(out) = &self.outgoing {
            paths.push(out.path.clone());
        }
        paths.extend(self.batch_queue.iter().cloned());
        if paths.is_empty() {
            return Resume::None;
        }
        Resume::Host {
            paths,
            room: self.room.clone(),
        }
    }

    // -----------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------

    async fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::Reconnect => {}
            Command::SetDownloadDir { dir } => {
                self.config.download_dir = dir.clone();
                self.log(
                    LogLevel::Info,
                    tf!(
                        "接收目录已设置为 {}",
                        "Download directory set to {}",
                        dir.display()
                    ),
                );
            }
            Command::Host { path } => self.cmd_host(path).await,
            Command::HostBatch { paths } => self.cmd_host_batch(paths).await,
            Command::Join { room } => self.cmd_join(room).await,
            Command::AcceptOffer { transfer_id } => self.accept_offer(transfer_id).await,
            Command::RejectOffer { transfer_id } => self.reject_offer(transfer_id).await,
            Command::AcceptRest => self.accept_rest_offers().await,
            Command::CancelTransfer => self.cancel_transfer().await,
            Command::Leave => self.leave_room().await,
        }
    }

    async fn cmd_host(&mut self, path: PathBuf) {
        self.cmd_host_batch(vec![path]).await;
    }

    async fn cmd_host_batch(&mut self, paths: Vec<PathBuf>) {
        // The room is kept after a transfer completes: either side may start
        // another send inside the same paired room (roles do not matter).
        if self.outgoing.is_some() || self.pending_prepare.is_some() || self.active_incoming() {
            self.error(t!(
                "当前有传输正在进行，请等待完成后再发送",
                "A transfer is in progress; wait for it to finish before sending"
            ));
            return;
        }
        if paths.is_empty() {
            self.error(t!(
                "请选择至少一个要发送的文件",
                "Choose at least one file to send"
            ));
            return;
        }
        let mut valid = Vec::new();
        for path in paths {
            match std::fs::metadata(&path) {
                Ok(m) if m.is_file() => valid.push(path),
                Ok(_) => self.error(tf!(
                    "所选路径不是普通文件：{}",
                    "Selected path is not a regular file: {}",
                    path.display()
                )),
                Err(e) => self.error(tf!(
                    "无法读取所选文件 {}：{e}",
                    "Cannot read selected file {}: {e}",
                    path.display()
                )),
            }
        }
        if valid.is_empty() {
            return;
        }
        if valid.len() > MAX_BATCH_FILES {
            self.error(tf!(
                "一次最多发送 {MAX_BATCH_FILES} 个文件（已选择 {} 个）",
                "At most {MAX_BATCH_FILES} files can be sent at once ({} selected)",
                valid.len()
            ));
            return;
        }
        let total = valid.len() as u32;
        let existing_room = self.room.clone();
        self.reset_batch_state();
        self.batch_total = total;
        self.batch_done = 0;
        self.batch_queue = valid.into_iter().collect();

        if let Some(code) = existing_room {
            // Reuse the current room and network path: the peer is either
            // already connected or will join shortly. Do not touch `self.role`
            // (it describes the room membership, not who sends now).
            self.log(
                LogLevel::Info,
                tf!(
                    "正在通过当前房间 {code} 发送 {total} 个文件（等待确认）",
                    "Sending {total} file(s) over the current room {code} (awaiting approval)"
                ),
            );
            if !self.start_next_queued(PreparePurpose::OfferToPeer) {
                self.reset_batch_state();
                self.error(t!(
                    "没有可发送的文件（读取或计算校验和失败）",
                    "No file to send (reading or checksum failed)"
                ));
            }
            return;
        }
        self.role = Some(RoomRole::Host);

        // Create the room first and hash the first file in the background.
        // The room code is shown to the user immediately, and the checksum of
        // a multi-gigabyte file no longer blocks the event loop (which used to
        // make the signaling connection look idle and get dropped).
        let code = self
            .config
            .preferred_room
            .take()
            .filter(|c| punch_proto::is_valid_room_code(c))
            .unwrap_or_else(generate_room_code);
        self.room = Some(code.clone());
        self.events.emit(CoreEvent::Room(RoomStatus::Joining {
            room: code.clone(),
            create: true,
        }));
        let msg = ClientMsg::Join {
            room: code.clone(),
            create: true,
            name: self.name.clone(),
            nat: self.nat,
            public_addr: Some(self.public_addr),
        };
        self.ws_send(&msg).await;

        if !self.start_next_queued(PreparePurpose::CreateRoom) {
            self.reset_batch_state();
            self.error(t!(
                    "没有可发送的文件（读取或计算校验和失败）",
                    "No file to send (reading or checksum failed)"
                ));
        }
    }

    /// Publish the first file of a host batch once its checksum is ready.
    ///
    /// The room itself was requested before the checksum started, so by now a
    /// peer may have joined and the path may already be up: in that case the
    /// offer goes out immediately. Otherwise the file simply waits.
    async fn create_room_for_host(&mut self) {
        let Some(code) = self.room.clone() else { return };
        let total = self.batch_total;
        if self.phase.is_connected() {
            self.on_path_connected().await;
            return;
        }
        if let Some(out) = &self.outgoing {
            let note = if self.peer.is_some() {
                t!(
                    "校验完成，正在与对端建立连接...",
                    "Checksum ready; connecting to the peer..."
                )
                .to_string()
            } else if total > 1 {
                tf!(
                    "等待对端加入房间 {code}（共 {total} 个文件待发送）...",
                    "Waiting for the peer to join room {code} ({total} files to send)..."
                )
            } else {
                tf!(
                    "等待对端加入房间 {code}...",
                    "Waiting for the peer to join room {code}..."
                )
            };
            self.events.emit(CoreEvent::Transfer(send_snapshot(
                out,
                TransferState::WaitingForPeer,
                0,
                0.0,
                None,
                Some(note),
            )));
        }
    }

    /// Offer a freshly prepared file to the peer that is already connected.
    async fn offer_pending_file(&mut self) {
        if self.outgoing.is_none() {
            return;
        }
        if self.phase.is_connected() {
            self.on_path_connected().await;
        }
    }

    /// Restore a host batch after the signaling connection came back.
    ///
    /// The room is re-created with the same code so the peer can join with the
    /// same code, and the files are hashed again from the digest cache (so
    /// re-sending a multi-gigabyte file does not recompute its BLAKE3 hash).
    async fn resume_host_batch(&mut self, paths: Vec<PathBuf>, room: Option<String>) {
        let mut valid = Vec::new();
        for path in paths {
            match std::fs::metadata(&path) {
                Ok(m) if m.is_file() => valid.push(path),
                Ok(_) => self.error(tf!(
                    "所选路径不是普通文件：{}，已跳过",
                    "Selected path is not a regular file: {}; skipped",
                    path.display()
                )),
                Err(e) => self.error(tf!(
                    "无法读取 {}：{e}，已跳过",
                    "Cannot read {}: {e}; skipped",
                    path.display()
                )),
            }
        }
        if valid.is_empty() {
            self.error(t!(
                    "没有可发送的文件（读取或计算校验和失败）",
                    "No file to send (reading or checksum failed)"
                ));
            return;
        }
        let total = valid.len() as u32;
        self.reset_batch_state();
        self.batch_total = total;
        self.batch_done = 0;
        self.batch_queue = valid.into_iter().collect();
        self.role = Some(RoomRole::Host);

        // Reuse the previous room code so the peer can join with it again.
        let code = room
            .filter(|c| punch_proto::is_valid_room_code(c))
            .unwrap_or_else(generate_room_code);
        self.room = Some(code.clone());
        self.events.emit(CoreEvent::Room(RoomStatus::Joining {
            room: code.clone(),
            create: true,
        }));
        self.log(
            LogLevel::Info,
            tf!(
                "信令已恢复，正在重新创建房间 {code} 并继续发送",
                "Signaling restored; recreating room {code} and resuming the send"
            ),
        );
        let msg = ClientMsg::Join {
            room: code,
            create: true,
            name: self.name.clone(),
            nat: self.nat,
            public_addr: Some(self.public_addr),
        };
        self.ws_send(&msg).await;

        if !self.start_next_queued(PreparePurpose::CreateRoom) {
            self.reset_batch_state();
            self.error(t!(
                    "没有可发送的文件（读取或计算校验和失败）",
                    "No file to send (reading or checksum failed)"
                ));
        }
    }

    /// Prepare and activate the next queued file: emit `Preparing`, hash the
    /// file on a background thread and leave the result in `self.outgoing` with
    /// stage `AwaitingPeer`. Files that cannot be read, hashed or opened are
    /// reported as failed and skipped.
    ///
    /// The checksum runs off the event loop: hashing a multi-gigabyte file
    /// takes minutes, and blocking the loop would freeze the signaling
    /// connection (which is then reaped as idle) for the whole time.
    fn start_next_queued(&mut self, purpose: PreparePurpose) -> bool {
        while let Some(path) = self.batch_queue.pop_front() {
            let total = self.batch_total.max(1);
            let index = (self.batch_done + 1).min(total);
            let file_name = path
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| "file.bin".to_string());
            let meta = match std::fs::metadata(&path) {
                Ok(m) if m.is_file() => m,
                Ok(_) => {
                    self.error(tf!(
                        "所选路径不是普通文件：{}，已跳过",
                        "Selected path is not a regular file: {}; skipped",
                        path.display()
                    ));
                    self.batch_done += 1;
                    continue;
                }
                Err(e) => {
                    self.error(tf!(
                        "无法读取 {}：{e}，已跳过",
                        "Cannot read {}: {e}; skipped",
                        path.display()
                    ));
                    self.batch_done += 1;
                    continue;
                }
            };
            let size = meta.len();
            let chunk_size = CHUNK_SIZE;
            let total_chunks_u64 = if size == 0 {
                0
            } else {
                (size + chunk_size as u64 - 1) / chunk_size as u64
            };
            if total_chunks_u64 > MAX_CHUNKS as u64 {
                self.error(tf!(
                    "{file_name} 过大，超出当前协议支持范围（最大约 {}），已跳过",
                    "{file_name} is too large for the current protocol (max about {}); skipped",
                    format_bytes(MAX_CHUNKS as u64 * CHUNK_SIZE as u64)
                ));
                self.batch_done += 1;
                continue;
            }
            let total_chunks = total_chunks_u64 as u32;
            let transfer_id = random_nonzero();
            let prep_msg = if total > 1 {
                tf!(
                    "正在计算 BLAKE3 校验和（第 {index}/{total} 个文件）...",
                    "Computing BLAKE3 checksum (file {index}/{total})..."
                )
            } else {
                t!("正在计算 BLAKE3 校验和...", "Computing BLAKE3 checksum...").to_string()
            };

            self.events.emit(CoreEvent::Transfer(TransferSnapshot {
                transfer_id,
                direction: Direction::Send,
                state: TransferState::Preparing,
                file_name: file_name.clone(),
                total_bytes: size,
                bytes_done: 0,
                speed_bps: 0.0,
                eta_secs: None,
                path: None,
                saved_to: None,
                message: Some(prep_msg),
                batch_index: index,
                batch_total: total,
            }));
            self.log(
                LogLevel::Info,
                if total > 1 {
                    tf!(
                        "准备发送 {file_name}（{}）· 第 {index}/{total} 个，正在计算 BLAKE3 校验和",
                        "Preparing to send {file_name} ({}) · file {index}/{total}, computing BLAKE3 checksum",
                        format_bytes(size)
                    )
                } else {
                    tf!(
                        "准备发送 {file_name}（{}），正在计算 BLAKE3 校验和",
                        "Preparing to send {file_name} ({}), computing BLAKE3 checksum",
                        format_bytes(size)
                    )
                },
            );

            let target = PrepareTarget {
                transfer_id,
                path: path.clone(),
                name: file_name.clone(),
                size,
                total_chunks,
                chunk_size,
                batch_index: index,
                batch_total: total,
                purpose,
            };
            self.pending_prepare = Some(target.clone());

            // Hash on the blocking pool and hand the result back through the
            // channel that the event loop polls. One pass computes both the
            // whole-file digest (for peers that only speak the legacy
            // protocol) and the per-segment digests used for incremental
            // verification.
            let tx = self.bg_tx.clone();
            let cache = self.hash_cache.clone();
            let hash_path = path.clone();
            let hash_delay = self.config.hash_delay;
            std::thread::spawn(move || {
                if !hash_delay.is_zero() {
                    std::thread::sleep(hash_delay);
                }
                let result = digest_file_cached(&hash_path, &cache, CHUNK_SIZE, SEGMENT_CHUNKS)
                    .map_err(|e| e.to_string());
                let _ = tx.send(PrepareOutcome::Hashed { target, digest: result });
            });
            return true;
        }
        false
    }

    /// Handle the result of a background checksum or verification job.
    async fn handle_prepare_outcome(&mut self, outcome: PrepareOutcome) {
        match outcome {
            PrepareOutcome::Hashed { target, digest } => {
                // A newer preparation superseded this one.
                if self
                    .pending_prepare
                    .as_ref()
                    .map(|p| p.transfer_id)
                    != Some(target.transfer_id)
                {
                    return;
                }
                self.pending_prepare = None;
                let digest = match digest {
                    Ok(digest) => digest,
                    Err(e) => {
                        let message =
                            tf!("计算校验和失败：{e}", "Failed to compute checksum: {e}");
                        self.events.emit(CoreEvent::Transfer(TransferSnapshot {
                            transfer_id: target.transfer_id,
                            direction: Direction::Send,
                            state: TransferState::Failed,
                            file_name: target.name.clone(),
                            total_bytes: target.size,
                            bytes_done: 0,
                            speed_bps: 0.0,
                            eta_secs: None,
                            path: None,
                            saved_to: None,
                            message: Some(message.clone()),
                            batch_index: target.batch_index,
                            batch_total: target.batch_total,
                        }));
                        self.error(tf!(
                            "计算校验和失败（{}）：{e}",
                            "Failed to compute checksum ({}): {e}",
                            target.name
                        ));
                        self.batch_done += 1;
                        self.continue_after_prepare(target.purpose);
                        return;
                    }
                };

                match Outgoing::new(
                    target.transfer_id,
                    target.path,
                    target.name.clone(),
                    digest,
                    target.total_chunks,
                    target.chunk_size,
                    target.batch_index,
                    target.batch_total,
                ) {
                    Ok(outgoing) => {
                        self.outgoing = Some(outgoing);
                        match target.purpose {
                            PreparePurpose::CreateRoom => self.create_room_for_host().await,
                            PreparePurpose::OfferToPeer => self.offer_pending_file().await,
                        }
                    }
                    Err(e) => {
                        let message = tf!("打开文件失败：{e}", "Failed to open file: {e}");
                        self.events.emit(CoreEvent::Transfer(TransferSnapshot {
                            transfer_id: target.transfer_id,
                            direction: Direction::Send,
                            state: TransferState::Failed,
                            file_name: target.name.clone(),
                            total_bytes: target.size,
                            bytes_done: 0,
                            speed_bps: 0.0,
                            eta_secs: None,
                            path: None,
                            saved_to: None,
                            message: Some(message.clone()),
                            batch_index: target.batch_index,
                            batch_total: target.batch_total,
                        }));
                        self.error(tf!(
                            "打开文件失败（{}）：{e}",
                            "Failed to open file ({}): {e}",
                            target.name
                        ));
                        self.batch_done += 1;
                        self.continue_after_prepare(target.purpose);
                    }
                }
            }
            PrepareOutcome::Verified { transfer_id, result } => {
                self.finish_verification(transfer_id, result).await;
            }
            PrepareOutcome::SegmentVerified {
                transfer_id,
                segment,
                result,
            } => {
                self.handle_segment_verified(transfer_id, segment, result).await;
            }
        }
    }

    /// Continue the batch after a file could not be prepared.
    fn continue_after_prepare(&mut self, purpose: PreparePurpose) {
        if !self.start_next_queued(purpose) {
            self.reset_batch_state();
            if matches!(purpose, PreparePurpose::CreateRoom) {
                self.error(t!(
                    "没有可发送的文件（读取或计算校验和失败）",
                    "No file to send (reading or checksum failed)"
                ));
            }
        }
    }

    fn reset_batch_state(&mut self) {
        self.batch_queue.clear();
        self.batch_total = 0;
        self.batch_done = 0;
    }

    /// Drop the remaining queued files of the active batch.
    fn abandon_batch(&mut self, reason: &str) {
        let remaining = self.batch_queue.len();
        let active_batch = self.batch_total > 1;
        self.reset_batch_state();
        if active_batch && remaining > 0 {
            self.log(
                LogLevel::Warn,
                tf!(
                    "已取消剩余的 {remaining} 个待发送文件：{reason}",
                    "Canceled the remaining {remaining} queued file(s): {reason}"
                ),
            );
        }
    }

    /// Called after the current outgoing file finished (completed or rejected):
    /// prepare the next queued file and start its offer when the path is up.
    async fn advance_batch(&mut self) {
        if self.batch_total <= 1 {
            self.reset_batch_state();
            return;
        }
        let total = self.batch_total;
        self.batch_done += 1;
        if self.batch_done >= total || self.batch_queue.is_empty() {
            let skipped = self.batch_queue.len();
            if skipped > 0 {
                self.log(
                    LogLevel::Warn,
                    tf!(
                        "批量发送已结束，跳过剩余 {skipped} 个文件",
                        "Batch send finished; skipped the remaining {skipped} file(s)"
                    ),
                );
            }
            self.reset_batch_state();
            return;
        }
        self.log(
            LogLevel::Info,
            tf!(
                "批量发送进度 {}/{}，继续发送下一个文件",
                "Batch progress {}/{}; continuing with the next file",
                self.batch_done,
                total
            ),
        );
        if !self.start_next_queued(PreparePurpose::OfferToPeer) {
            self.reset_batch_state();
            return;
        }
        // The room and path normally stay up between files; if the path dropped,
        // `on_path_connected` will offer this file once it is back.
        if self.phase.is_connected() {
            self.on_path_connected().await;
        }
    }

    async fn cmd_join(&mut self, room: String) {
        if self.room.is_some() {
            self.error(t!(
                "当前已在房间中，请先离开房间",
                "Already in a room; leave the room first"
            ));
            return;
        }
        let Some(code) = normalize_room_code(&room) else {
            self.error(t!(
                "房间码格式不正确，应为 6 位字母数字（不含 0/O/1/I）",
                "Invalid room code; expected 6 alphanumeric characters (excluding 0/O/1/I)"
            ));
            return;
        };
        self.role = Some(RoomRole::Guest);
        self.room = Some(code.clone());
        self.events.emit(CoreEvent::Room(RoomStatus::Joining {
            room: code.clone(),
            create: false,
        }));
        self.log(
            LogLevel::Info,
            tf!("正在加入房间 {code} ...", "Joining room {code} ..."),
        );
        let msg = ClientMsg::Join {
            room: code,
            create: false,
            name: self.name.clone(),
            nat: self.nat,
            public_addr: Some(self.public_addr),
        };
        self.ws_send(&msg).await;
    }

    // -----------------------------------------------------------------------
    // Signaling messages from the server
    // -----------------------------------------------------------------------

    async fn handle_server_msg(&mut self, msg: ServerMsg) {
        match msg {
            ServerMsg::Welcome { .. } => {}
            ServerMsg::Pong { .. } => {
                // Legacy application-level heartbeat reply (older/newer peers
                // may still send it); the link is alive.
                self.last_pong_at = Instant::now();
                self.pong_seen = true;
            }
            ServerMsg::RoomWaiting { room } => {
                if self.role != Some(RoomRole::Host) {
                    return;
                }
                self.room = Some(room.clone());
                self.events.emit(CoreEvent::Room(RoomStatus::Waiting { room: room.clone() }));
                self.set_phase(ConnectionPhase::WaitingForPeer { room: room.clone() });
                if let Some(out) = &self.outgoing {
                    self.events.emit(CoreEvent::Transfer(send_snapshot(
                        out,
                        TransferState::WaitingForPeer,
                        0,
                        0.0,
                        None,
                        Some(if out.batch_total > 1 {
                            tf!(
                                "房间 {room} 已创建，等待对端加入（共 {} 个文件，第 {}/{} 个）",
                                "Room {room} created; waiting for the peer ({} files, {} of {})",
                                out.batch_total,
                                out.batch_index,
                                out.batch_total
                            )
                        } else {
                            tf!(
                                "房间 {room} 已创建，等待对端加入",
                                "Room {room} created; waiting for the peer"
                            )
                        }),
                    )));
                }
                self.log(
                    LogLevel::Success,
                    tf!(
                        "房间 {room} 已创建，等待对端输入房间码加入",
                        "Room {room} created; waiting for the peer to enter the code"
                    ),
                );
            }
            ServerMsg::RoomPaired {
                room,
                peer,
                session_id,
                token,
            } => {
                let role = self.role.unwrap_or(if self.outgoing.is_some() {
                    RoomRole::Host
                } else {
                    RoomRole::Guest
                });
                self.role = Some(role);
                self.room = Some(room.clone());
                self.peer = Some(peer.clone());
                self.session_id = session_id;
                self.token = token;
                self.peer_nat = Some(peer.nat);
                self.peer_candidates.clear();
                self.path = None;
                self.peer_addr = None;
                self.relay_alloc = None;
                self.relay_reason = None;
                self.relay_bind_deadline = None;
                self.relay_req_deadline = None;
                self.direct_deadline = None;
                self.last_punch_at = None;
                self.last_keepalive_at = None;

                // The UDP mapping learned at startup may have expired while the
                // signaling socket waited for a peer. Refresh it on the same
                // socket now, before handing out candidates, so both sides punch
                // the live external port rather than a stale binding.
                if let Some(fresh) = refresh_public_addr(&mut self.io, &self.nat_config).await {
                    self.public_addr = fresh;
                }

                self.events.emit(CoreEvent::Room(RoomStatus::Paired {
                    room: room.clone(),
                    role,
                    peer: peer.clone(),
                }));
                self.log(
                    LogLevel::Success,
                    tf!(
                        "已匹配对端：{}（{}，映射 {}）",
                        "Peer matched: {} ({}, mapping {})",
                        peer.name,
                        i18n::nat_label(peer.nat),
                        peer.public_addr
                            .map(|a| a.to_string())
                            .unwrap_or_else(|| t!("未知", "Unknown").into())
                    ),
                );
                self.set_phase(ConnectionPhase::ExchangingCandidates);
                self.candidates_deadline = Some(Instant::now() + self.config.candidates_timeout);

                if let Some(out) = &self.outgoing {
                    self.events.emit(CoreEvent::Transfer(send_snapshot(
                        out,
                        TransferState::WaitingForPeer,
                        0,
                        0.0,
                        None,
                        Some(
                            t!(
                                "已匹配对端，正在交换候选地址...",
                                "Peer matched; exchanging candidate addresses..."
                            )
                            .into(),
                        ),
                    )));
                }

                let payload = SignalPayload::Candidates {
                    candidates: self.candidate_list(),
                    nat: self.nat,
                    public_addr: Some(self.public_addr),
                };
                let msg = ClientMsg::Signal {
                    to: peer.id,
                    payload,
                };
                self.ws_send(&msg).await;
            }
            ServerMsg::Signal { from, payload } => {
                if self.peer.as_ref().is_none_or(|p| p.id != from) {
                    return;
                }
                match payload {
                    SignalPayload::Candidates {
                        candidates,
                        nat,
                        public_addr,
                    } => {
                        let mut seen = HashSet::new();
                        self.peer_candidates = candidates
                            .into_iter()
                            .filter(|a| seen.insert(*a))
                            .collect();
                        self.peer_nat = Some(nat);
                        if let Some(peer) = self.peer.as_mut() {
                            peer.nat = nat;
                            if public_addr.is_some() {
                                peer.public_addr = public_addr;
                            }
                        }
                        tracing::debug!(
                            count = self.peer_candidates.len(),
                            "received peer candidates"
                        );
                        self.begin_connection().await;
                    }
                }
            }
            ServerMsg::PeerLeft { peer_id } => {
                if self.peer.as_ref().is_some_and(|p| p.id == peer_id) {
                    self.handle_peer_left().await;
                }
            }
            ServerMsg::RelayAllocated {
                relay_addr,
                session_id,
                token,
                peer_ids,
            } => {
                let Some(peer) = &self.peer else { return };
                if !peer_ids.contains(&self.peer_id) || !peer_ids.contains(&peer.id) {
                    return;
                }
                self.begin_relay(relay_addr, session_id, token).await;
            }
            ServerMsg::Error { code, message } => {
                // A host batch that re-creates its room after a reconnect can race
                // the server, which still holds the old room until the dead connection
                // times out. Switch to a fresh room code instead of failing the batch.
                if code == punch_proto::signal::error_code::ROOM_EXISTS && self.rejoin_with_new_room().await {
                    return;
                }
                // Error while joining / creating a room: roll back local intent.
                let joining = self.peer.is_none() && self.role.is_some();
                if joining {
                    let role = self.role;
                    self.ws_leave_quiet().await;
                    self.reset_room_state();
                    self.incoming = None;
                    if role == Some(RoomRole::Host) {
                        if let Some(out) = self.outgoing.take() {
                            self.events.emit(CoreEvent::Transfer(send_snapshot(
                                &out,
                                TransferState::Failed,
                                0,
                                0.0,
                                None,
                                Some(message.clone()),
                            )));
                            self.events.emit(CoreEvent::History(send_history(
                                &out,
                                TransferState::Failed,
                                None,
                                "—",
                                Some(message.clone()),
                            )));
                        }
                    }
                    self.events.emit(CoreEvent::Room(RoomStatus::None));
                    self.set_phase(ConnectionPhase::Idle);
                }
                self.error(tf!(
                    "服务器错误（{code}）：{message}",
                    "Server error ({code}): {message}"
                ));
            }
        }
    }

    /// Re-request a host room under a fresh code after the server answered
    /// `ROOM_EXISTS`. Returns `true` when a new join request was sent.
    async fn rejoin_with_new_room(&mut self) -> bool {
        if self.room_retried
            || self.role != Some(RoomRole::Host)
            || self.peer.is_some()
            || self.pending_prepare.is_none() && self.outgoing.is_none()
        {
            return false;
        }
        let Some(old) = self.room.clone() else { return false };
        let new = generate_room_code();
        self.room_retried = true;
        self.room = Some(new.clone());
        self.events.emit(CoreEvent::Room(RoomStatus::Joining {
            room: new.clone(),
            create: true,
        }));
        self.log(
            LogLevel::Warn,
            tf!(
                "房间 {old} 仍被服务器占用（旧连接尚未超时），已更换房间码 {new}，请通知对端使用新房间码",
                "Room {old} is still occupied on the server (old connection has not timed out); switched to room code {new} — tell the peer to use the new code"
            ),
        );
        let msg = ClientMsg::Join {
            room: new,
            create: true,
            name: self.name.clone(),
            nat: self.nat,
            public_addr: Some(self.public_addr),
        };
        self.ws_send(&msg).await
    }

    async fn ws_leave_quiet(&mut self) {
        let msg = ClientMsg::Leave;
        if let Ok(text) = serde_json::to_string(&msg) {
            let _ = self.ws_tx.send(Message::Text(text.into())).await;
        }
    }

    fn reset_peer_state(&mut self) {
        self.peer = None;
        self.peer_nat = None;
        self.peer_candidates.clear();
        self.session_id = 0;
        self.token = 0;
        self.path = None;
        self.peer_addr = None;
        self.relay_reason = None;
        self.direct_deadline = None;
        self.candidates_deadline = None;
        self.last_punch_at = None;
        self.relay_req_deadline = None;
        self.last_relay_req_at = None;
        self.relay_alloc = None;
        self.relay_bind_deadline = None;
        self.last_relay_bind_at = None;
        self.relay_wait_logged = false;
        self.last_keepalive_at = None;
    }

    fn reset_room_state(&mut self) {
        self.room = None;
        self.role = None;
        self.accept_rest = false;
        self.room_retried = false;
        self.rejected_offers.clear();
        self.reset_batch_state();
        self.reset_peer_state();
    }

    // -----------------------------------------------------------------------
    // NAT traversal
    // -----------------------------------------------------------------------

    fn candidate_list(&self) -> Vec<SocketAddr> {
        let mut out = Vec::new();
        let port = self.local_addr.port();
        if !self.local_addr.ip().is_unspecified() {
            out.push(self.local_addr);
        }
        if !self.local_addr.ip().is_loopback() {
            if let Some(ip) = detect_local_ipv4() {
                out.push(SocketAddr::new(ip, port));
            }
            out.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
        }
        out.push(self.public_addr);
        let mut seen = HashSet::new();
        out.into_iter().filter(|a| seen.insert(*a)).collect()
    }

    async fn begin_connection(&mut self) {
        self.candidates_deadline = None;
        let remote = self.peer_nat.unwrap_or(NatType::Unknown);
        if self.config.force_relay {
            self.request_relay(RelayReason::Forced).await;
            return;
        }
        if self.peer_candidates.is_empty() {
            self.request_relay(RelayReason::PunchTimeout).await;
            return;
        }
        if NatType::can_punch_direct(self.nat, remote) {
            self.set_phase(ConnectionPhase::Punching);
            self.log(
                LogLevel::Info,
                tf!(
                    "开始 UDP 打洞：{} × {}（候选地址 {} 个）",
                    "Starting UDP punching: {} × {} ({} candidate address(es))",
                    i18n::nat_label(self.nat),
                    i18n::nat_label(remote),
                    self.peer_candidates.len()
                ),
            );
            self.direct_deadline = Some(Instant::now() + self.config.direct_timeout);
            self.last_punch_at = None;
            self.tick_punch().await;
        } else {
            let reason = if self.nat == NatType::Symmetric && remote == NatType::Symmetric {
                RelayReason::SymmetricSymmetric
            } else if self.nat == NatType::Symmetric || remote == NatType::Symmetric {
                RelayReason::SymmetricRestricted
            } else {
                RelayReason::PunchTimeout
            };
            self.request_relay(reason).await;
        }
    }

    async fn request_relay(&mut self, reason: RelayReason) {
        let now = Instant::now();
        self.relay_reason = Some(reason);
        self.direct_deadline = None;
        self.candidates_deadline = None;
        self.relay_req_deadline = Some(now + RELAY_TIMEOUT);
        self.last_relay_req_at = Some(now);
        self.set_phase(ConnectionPhase::RelayRequested { reason });
        self.log(
            LogLevel::Warn,
            tf!(
                "TURN 兜底触发：{}。正在申请中继会话...",
                "TURN fallback triggered: {}. Requesting a relay session...",
                reason.label()
            ),
        );
        if let Some(to) = self.peer.as_ref().map(|p| p.id) {
            self.ws_send(&ClientMsg::AllocateRelay { to }).await;
        }
    }

    async fn begin_relay(&mut self, relay_addr: SocketAddr, relay_sid: u64, relay_tok: u64) {
        let same = self
            .relay_alloc
            .is_some_and(|a| a.session_id == relay_sid && a.relay_addr == relay_addr);
        if same
            && matches!(
                self.phase,
                ConnectionPhase::RelayConnecting { .. } | ConnectionPhase::RelayConnected { .. }
            )
        {
            return;
        }
        let reason = self.relay_reason.unwrap_or(RelayReason::PeerFallback);
        let previous_direct = matches!(self.phase, ConnectionPhase::DirectConnected { .. });
        self.relay_reason = Some(if previous_direct { RelayReason::PeerFallback } else { reason });
        let reason = self.relay_reason.unwrap();
        self.relay_alloc = Some(RelayAlloc {
            relay_addr,
            session_id: relay_sid,
            token: relay_tok,
        });
        // From this point on the relay is authoritative; any direct path is abandoned
        // so both sides converge on the same transport.
        self.path = None;
        self.peer_addr = None;
        self.direct_deadline = None;
        self.candidates_deadline = None;
        self.relay_req_deadline = None;
        self.relay_bind_deadline = Some(Instant::now() + self.config.relay_timeout);
        self.last_relay_bind_at = None;
        self.relay_wait_logged = false;
        self.last_keepalive_at = None;
        self.set_phase(ConnectionPhase::RelayConnecting { relay_addr, reason });
        if previous_direct {
            self.log(
                LogLevel::Warn,
                t!(
                    "对端已切换至 TURN 中继，本端放弃直连并同步切换",
                    "The peer switched to the TURN relay; abandoning direct and following"
                ),
            );
        } else {
            self.log(
                LogLevel::Warn,
                tf!(
                    "TURN 中继会话已分配：{relay_addr}，正在绑定中继端点...",
                    "TURN relay session allocated: {relay_addr}; binding relay endpoint..."
                ),
            );
        }
    }

    async fn tick_punch(&mut self) {
        let now = Instant::now();
        if self.last_punch_at.is_some_and(|t| now.duration_since(t) < Duration::from_millis(120)) {
            return;
        }
        self.last_punch_at = Some(now);
        let nonce = self.started_at.elapsed().as_millis() as u64;
        let pkt = build_packet(
            PacketKind::Punch,
            self.session_id,
            self.token,
            self.peer_id,
            &nonce.to_be_bytes(),
        );
        let candidates = self.peer_candidates.clone();
        for addr in candidates {
            let _ = self.io.send_to(&pkt, addr).await;
        }
    }

    async fn send_relay_bind(&mut self) {
        let Some(alloc) = self.relay_alloc else { return };
        let pkt = build_packet(
            PacketKind::RelayBind,
            alloc.session_id,
            alloc.token,
            self.peer_id,
            &[],
        );
        let _ = self.io.send_to(&pkt, alloc.relay_addr).await;
    }

    // -----------------------------------------------------------------------
    // Datagram dispatch
    // -----------------------------------------------------------------------

    async fn handle_datagram(&mut self, data: &[u8], src: SocketAddr) {
        // Relay server traffic (BindOk / PeerReady / forwarded RelayData).
        if let Some(alloc) = self.relay_alloc {
            if src == alloc.relay_addr {
                if let Some(h) = decode_header(data) {
                    if h.session_id == alloc.session_id && h.token == alloc.token {
                        let payload = &data[HEADER_LEN..];
                        match h.kind {
                            PacketKind::RelayBindOk => {
                                if let Some(ok) = decode_relay_bind_ok(payload) {
                                    if ok.peer_bound {
                                        self.mark_relay_connected().await;
                                    } else if !self.relay_wait_logged {
                                        self.relay_wait_logged = true;
                                        self.log(
                                            LogLevel::Info,
                                            t!(
                                                "中继端点已绑定，等待对端完成绑定...",
                                                "Relay endpoint bound; waiting for the peer to bind..."
                                            ),
                                        );
                                    }
                                }
                                return;
                            }
                            PacketKind::RelayPeerReady => {
                                self.mark_relay_connected().await;
                                return;
                            }
                            PacketKind::RelayData => {
                                if let Some(inner) = decode_relay_data(payload) {
                                    let inner = inner.to_vec();
                                    self.process_peer_packet(&inner, None).await;
                                }
                                return;
                            }
                            _ => return,
                        }
                    }
                }
            }
        }
        self.process_peer_packet(data, Some(src)).await;
    }

    /// Handle a packet authenticated by the direct session token. `direct_src`
    /// is `Some(addr)` for a datagram received straight from the internet, or
    /// `None` when it was unwrapped from a RelayData envelope.
    async fn process_peer_packet(&mut self, data: &[u8], direct_src: Option<SocketAddr>) {
        let Some(h) = decode_header(data) else { return };
        if self.session_id == 0 || h.session_id != self.session_id || h.token != self.token {
            return;
        }
        let Some(peer_id) = self.peer.as_ref().map(|p| p.id) else { return };
        if h.from != peer_id {
            return;
        }
        let payload = &data[HEADER_LEN..];

        if let Some(src) = direct_src {
            match self.phase.clone() {
                ConnectionPhase::ExchangingCandidates | ConnectionPhase::Punching => {
                    match h.kind {
                        PacketKind::Punch => {
                            let nonce = if payload.len() >= 8 {
                                let mut b = [0u8; 8];
                                b.copy_from_slice(&payload[..8]);
                                b
                            } else {
                                [0u8; 8]
                            };
                            let ack = build_packet(
                                PacketKind::PunchAck,
                                self.session_id,
                                self.token,
                                self.peer_id,
                                &nonce,
                            );
                            let _ = self.io.send_to(&ack, src).await;
                            self.mark_direct_connected(src, None).await;
                            return;
                        }
                        PacketKind::PunchAck => {
                            let rtt = if payload.len() >= 8 {
                                let mut b = [0u8; 8];
                                b.copy_from_slice(&payload[..8]);
                                let sent = u64::from_be_bytes(b);
                                Some((self.started_at.elapsed().as_millis() as u64).saturating_sub(sent))
                            } else {
                                None
                            };
                            self.mark_direct_connected(src, rtt).await;
                            return;
                        }
                        PacketKind::Keepalive | PacketKind::Control | PacketKind::Data | PacketKind::DataAck => {
                            self.mark_direct_connected(src, None).await;
                        }
                        _ => return,
                    }
                }
                ConnectionPhase::DirectConnected { .. } => {
                    if self.peer_addr != Some(src) {
                        return;
                    }
                    match h.kind {
                        PacketKind::Punch => {
                            let nonce = if payload.len() >= 8 {
                                let mut b = [0u8; 8];
                                b.copy_from_slice(&payload[..8]);
                                b
                            } else {
                                [0u8; 8]
                            };
                            let ack = build_packet(
                                PacketKind::PunchAck,
                                self.session_id,
                                self.token,
                                self.peer_id,
                                &nonce,
                            );
                            let _ = self.io.send_to(&ack, src).await;
                            return;
                        }
                        PacketKind::PunchAck | PacketKind::Keepalive => return,
                        PacketKind::Control | PacketKind::Data | PacketKind::DataAck => {}
                        _ => return,
                    }
                }
                // Once the relay is in use (or while still idle), stray direct packets are ignored.
                _ => return,
            }
        } else {
            match self.phase {
                ConnectionPhase::RelayConnecting { .. } => self.mark_relay_connected().await,
                ConnectionPhase::RelayConnected { .. } => {}
                _ => return,
            }
        }

        match h.kind {
            PacketKind::Control => {
                if let Some(msg) = decode_control(payload) {
                    self.handle_control(msg).await;
                }
            }
            PacketKind::Data => {
                if let Some(dp) = decode_data_packet(payload) {
                    let chunk = dp.payload.to_vec();
                    self.handle_data(dp.transfer_id, dp.seq, &chunk).await;
                }
            }
            PacketKind::DataAck => {
                if let Some(ack) = decode_data_ack(payload) {
                    self.handle_ack(ack.transfer_id, ack.seq).await;
                }
            }
            _ => {}
        }
    }

    async fn mark_direct_connected(&mut self, src: SocketAddr, rtt_ms: Option<u64>) {
        if !matches!(
            self.phase,
            ConnectionPhase::ExchangingCandidates | ConnectionPhase::Punching
        ) {
            return;
        }
        self.path = Some(PathMode::Direct);
        self.peer_addr = Some(src);
        self.direct_deadline = None;
        self.candidates_deadline = None;
        self.last_keepalive_at = None;
        self.relay_reason = None;
        let local = self.local_addr;
        let peer_name = self.peer_name();
        self.set_phase(ConnectionPhase::DirectConnected {
            local_addr: local,
            peer_addr: src,
            rtt_ms,
        });
        let rtt_text = rtt_ms
            .map(|r| tf!("，RTT {} ms", ", RTT {} ms", r))
            .unwrap_or_default();
        self.log(
            LogLevel::Success,
            tf!(
                "UDP 打洞成功：与 {peer_name} 建立 P2P 直连（对端映射 {src}{rtt_text}）",
                "UDP punching succeeded: P2P direct connection to {peer_name} (peer mapping {src}{rtt_text})"
            ),
        );
        self.on_path_connected().await;
    }

    async fn mark_relay_connected(&mut self) {
        if matches!(self.phase, ConnectionPhase::RelayConnected { .. }) {
            return;
        }
        let Some(alloc) = self.relay_alloc else { return };
        if !matches!(
            self.phase,
            ConnectionPhase::RelayConnecting { .. } | ConnectionPhase::RelayRequested { .. }
        ) {
            return;
        }
        let reason = self.relay_reason.unwrap_or(RelayReason::PeerFallback);
        self.path = Some(PathMode::Relay);
        self.peer_addr = None;
        self.relay_bind_deadline = None;
        self.last_keepalive_at = None;
        self.set_phase(ConnectionPhase::RelayConnected {
            relay_addr: alloc.relay_addr,
            reason,
        });
        self.log(
            LogLevel::Warn,
            tf!(
                "TURN 中继兜底已生效：流量经 {} 转发（{}）",
                "TURN relay fallback active: traffic forwarded via {} ({})",
                alloc.relay_addr,
                reason.short()
            ),
        );
        self.log(
            LogLevel::Success,
            tf!(
                "中继链路已连通。回退原因：{}",
                "Relay path connected. Fallback reason: {}",
                reason.label()
            ),
        );
        self.on_path_connected().await;
    }

    async fn on_path_connected(&mut self) {
        let now = Instant::now();
        let mut offer_snap = None;
        let mut need_offer = false;
        if let Some(out) = self.outgoing.as_mut() {
            if matches!(out.stage, SendStage::AwaitingPeer) {
                out.stage = SendStage::Offering {
                    next_offer_at: now,
                    deadline: now + self.config.offer_timeout,
                };
                offer_snap = Some(send_snapshot(
                    out,
                    TransferState::WaitingAccept,
                    0,
                    0.0,
                    self.path,
                    Some(
                        t!(
                            "连接已建立，正在等待对方确认接收文件",
                            "Connection established; waiting for the peer to accept the file"
                        )
                        .into(),
                    ),
                ));
                need_offer = true;
            }
        }
        if let Some(s) = offer_snap {
            self.events.emit(CoreEvent::Transfer(s));
            self.log(
                LogLevel::Info,
                t!(
                    "已发送文件传输请求，等待对方确认...",
                    "File transfer request sent; waiting for approval..."
                ),
            );
        }
        if need_offer {
            self.send_offer().await;
        }
    }

    async fn fail_connection(&mut self, reason: &str) {
        self.error(reason);
        if self.active_outgoing() {
            self.abort_outgoing(TransferState::Failed, reason, false).await;
        }
        if self.active_incoming() {
            self.abort_incoming(TransferState::Failed, reason, false).await;
        }
        self.ws_send(&ClientMsg::Leave).await;
        self.reset_room_state();
        self.events.emit(CoreEvent::Room(RoomStatus::None));
        self.set_phase(ConnectionPhase::Idle);
    }

    // -----------------------------------------------------------------------
    // Peer lifecycle
    // -----------------------------------------------------------------------

    fn active_outgoing(&self) -> bool {
        matches!(
            self.outgoing.as_ref().map(|o| &o.stage),
            Some(
                SendStage::Offering { .. }
                    | SendStage::Streaming(_)
                    | SendStage::AwaitingResult { .. }
                    | SendStage::Repairing(_)
            )
        )
    }

    fn active_incoming(&self) -> bool {
        matches!(
            self.incoming.as_ref().map(|i| &i.stage),
            Some(IncomingStage::Offered | IncomingStage::Receiving(_) | IncomingStage::Verifying)
        )
    }

    async fn handle_peer_left(&mut self) {
        let Some(left_peer) = self.peer.as_ref().map(|p| p.name.clone()) else { return };
        let role = self.role;
        let had_active = self.active_outgoing() || self.active_incoming();

        if self.active_outgoing() {
            self.abort_outgoing(
                TransferState::Failed,
                t!("对端已离开，传输中断", "Peer left; transfer interrupted"),
                false,
            )
            .await;
        }
        if self.active_incoming() {
            self.abort_incoming(
                TransferState::Failed,
                t!("对端已离开，传输中断", "Peer left; transfer interrupted"),
                false,
            )
            .await;
        }
        self.reset_peer_state();

        if had_active {
            // The transfer is dead; close the room and return to idle.
            if role == Some(RoomRole::Host) {
                self.ws_leave_quiet().await;
            }
            self.reset_room_state();
            self.events.emit(CoreEvent::Room(RoomStatus::None));
            self.set_phase(ConnectionPhase::Idle);
            self.log(
                LogLevel::Warn,
                tf!(
                    "对端 {left_peer} 已离开，本次传输已终止",
                    "Peer {left_peer} left; transfer terminated"
                ),
            );
            return;
        }

        match role {
            Some(RoomRole::Host) => {
                if let Some(room) = self.room.clone() {
                    if self.outgoing.is_none() && !self.batch_queue.is_empty() {
                        // Peer left while the next batch file was being prepared.
                        let skipped = self.batch_queue.len();
                        self.reset_batch_state();
                        self.events.emit(CoreEvent::Room(RoomStatus::Waiting { room: room.clone() }));
                        self.set_phase(ConnectionPhase::WaitingForPeer { room });
                        self.log(
                            LogLevel::Warn,
                            tf!(
                                "对端 {left_peer} 已离开，剩余 {skipped} 个待发送文件已取消",
                                "Peer {left_peer} left; the remaining {skipped} queued file(s) were canceled"
                            ),
                        );
                        return;
                    }
                    if let Some(out) = self.outgoing.as_mut() {
                        out.stage = SendStage::AwaitingPeer;
                    }
                    self.events.emit(CoreEvent::Room(RoomStatus::Waiting { room: room.clone() }));
                    self.set_phase(ConnectionPhase::WaitingForPeer { room: room.clone() });
                    if let Some(out) = &self.outgoing {
                        self.events.emit(CoreEvent::Transfer(send_snapshot(
                            out,
                            TransferState::WaitingForPeer,
                            0,
                            0.0,
                            None,
                            Some(
                                t!(
                                    "对端已离开，等待新节点加入房间",
                                    "Peer left; waiting for a new peer to join the room"
                                )
                                .into(),
                            ),
                        )));
                    }
                    self.log(
                        LogLevel::Warn,
                        tf!(
                            "对端 {left_peer} 已离开，房间 {room} 继续等待新节点加入",
                            "Peer {left_peer} left; room {room} keeps waiting for a new peer"
                        ),
                    );
                }
            }
            _ => {
                self.reset_room_state();
                self.events.emit(CoreEvent::Room(RoomStatus::None));
                self.set_phase(ConnectionPhase::Idle);
                self.log(
                    LogLevel::Warn,
                    tf!(
                        "房主 {left_peer} 已关闭房间",
                        "Host {left_peer} closed the room"
                    ),
                );
            }
        }
    }

    async fn leave_room(&mut self) {
        let had_room = self.room.is_some();
        if self.active_outgoing() {
            self.abort_outgoing(
                TransferState::Canceled,
                t!("已离开房间，传输取消", "Left the room; transfer canceled"),
                false,
            )
            .await;
        } else {
            self.outgoing = None;
        }
        if self.active_incoming() {
            self.abort_incoming(
                TransferState::Canceled,
                t!("已离开房间，传输取消", "Left the room; transfer canceled"),
                false,
            )
            .await;
        } else {
            self.incoming = None;
        }
        if had_room {
            self.ws_send(&ClientMsg::Leave).await;
        }
        self.reset_room_state();
        self.events.emit(CoreEvent::Room(RoomStatus::None));
        self.set_phase(ConnectionPhase::Idle);
        if had_room {
            self.log(LogLevel::Info, t!("已离开房间", "Left the room"));
        }
    }

    async fn on_disconnect(&mut self, reason: &str) {
        if self.active_outgoing() {
            self.abort_outgoing(TransferState::Failed, reason, false).await;
        }
        if self.active_incoming() {
            self.abort_incoming(TransferState::Failed, reason, false).await;
        }
        self.outgoing = None;
        self.incoming = None;
        self.reset_room_state();
    }

    async fn cancel_transfer(&mut self) {
        if self.active_outgoing() {
            self.abort_outgoing(
                TransferState::Canceled,
                t!("已取消发送", "Send canceled"),
                true,
            )
            .await;
            self.abandon_batch(t!("发送已取消", "Send canceled"));
            return;
        }
        if self.active_incoming() {
            self.abort_incoming(
                TransferState::Canceled,
                t!("已取消接收", "Receive canceled"),
                true,
            )
            .await;
        }
    }

    async fn abort_outgoing(&mut self, state: TransferState, message: &str, notify_peer: bool) {
        let Some(out) = self.outgoing.take() else { return };
        let bytes = out.acked_bytes();
        let path = self.path;
        let peer_name = self.peer_name();
        let snap = send_snapshot(&out, state, bytes, 0.0, path, Some(message.to_string()));
        let hist = send_history(&out, state, path, &peer_name, Some(message.to_string()));
        self.events.emit(CoreEvent::Transfer(snap));
        self.events.emit(CoreEvent::History(hist));
        self.log(
            LogLevel::Warn,
            tf!(
                "发送已终止（{}）：{} — {message}",
                "Send terminated ({}): {} — {message}",
                state.label(),
                out.name
            ),
        );
        if notify_peer {
            self.send_control(&ControlMsg::Cancel {
                transfer_id: out.transfer_id,
                reason: message.to_string(),
            })
            .await;
        }
    }

    async fn abort_incoming(&mut self, state: TransferState, message: &str, notify_peer: bool) {
        let Some(mut inc) = self.incoming.take() else { return };
        let save_path = inc.save_path().map(|p| p.to_path_buf());
        // Keep the file only if it had already been verified and completed.
        let keep_file = matches!(inc.stage, IncomingStage::ResultPending { ok: true, .. } | IncomingStage::Done);
        if !keep_file {
            discard_incoming(&mut inc);
        }
        let path = self.path;
        let peer_name = self.peer_name();
        let snap = recv_snapshot(
            &inc,
            state,
            0,
            0.0,
            path,
            if keep_file { save_path } else { None },
            Some(message.to_string()),
        );
        let hist = recv_history(
            &inc,
            state,
            path,
            &peer_name,
            if keep_file { inc.save_path().map(|p| p.to_path_buf()) } else { None },
            Some(message.to_string()),
        );
        self.events.emit(CoreEvent::Transfer(snap));
        self.events.emit(CoreEvent::History(hist));
        self.log(
            LogLevel::Warn,
            tf!(
                "接收已终止（{}）：{} — {message}",
                "Receive terminated ({}): {} — {message}",
                state.label(),
                inc.name
            ),
        );
        if notify_peer {
            self.send_control(&ControlMsg::Cancel {
                transfer_id: inc.transfer_id,
                reason: message.to_string(),
            })
            .await;
        }
    }

    // -----------------------------------------------------------------------
    // Outgoing packet helpers
    // -----------------------------------------------------------------------

    async fn send_peer_packet(&mut self, kind: PacketKind, payload: &[u8]) -> bool {
        let Some(path) = self.path else { return false };
        if self.session_id == 0 {
            return false;
        }
        let pkt = build_packet(kind, self.session_id, self.token, self.peer_id, payload);
        match path {
            PathMode::Direct => {
                let Some(addr) = self.peer_addr else { return false };
                let _ = self.io.send_to(&pkt, addr).await;
                true
            }
            PathMode::Relay => {
                let Some(alloc) = self.relay_alloc else { return false };
                let wrapped = build_relay_data(alloc.session_id, alloc.token, self.peer_id, &pkt);
                let _ = self.io.send_to(&wrapped, alloc.relay_addr).await;
                true
            }
        }
    }

    async fn send_control(&mut self, msg: &ControlMsg) {
        let payload = encode_control(msg);
        self.send_peer_packet(PacketKind::Control, &payload).await;
    }

    async fn send_offer(&mut self) {
        let Some(out) = self.outgoing.as_ref() else { return };
        let msg = out.offer_msg();
        self.send_control(&msg).await;
    }

    async fn send_chunks(&mut self, seqs: Vec<u32>) {
        for seq in seqs {
            let Some(out) = self.outgoing.as_ref() else { break };
            let transfer_id = out.transfer_id;
            let chunk = match out.read_chunk(seq) {
                Ok(c) => c,
                Err(e) => {
                    self.error(tf!(
                        "读取文件分块失败：{e}",
                        "Failed to read file chunk: {e}"
                    ));
                    continue;
                }
            };
            let payload = encode_data_payload(transfer_id, seq, &chunk);
            self.send_peer_packet(PacketKind::Data, &payload).await;
        }
    }

    // -----------------------------------------------------------------------
    // Control / data handlers
    // -----------------------------------------------------------------------

    async fn accept_rest_offers(&mut self) {
        let pending = self
            .incoming
            .as_ref()
            .filter(|inc| matches!(inc.stage, IncomingStage::Offered))
            .map(|inc| inc.transfer_id);
        if let Some(transfer_id) = pending {
            self.accept_rest = true;
            self.accept_offer(transfer_id).await;
        }
    }

    async fn accept_offer(&mut self, transfer_id: u64) {
        let pending = matches!(
            &self.incoming,
            Some(inc) if inc.transfer_id == transfer_id && matches!(inc.stage, IncomingStage::Offered)
        );
        if !pending {
            return;
        }
        let dir = self.config.download_dir.clone();
        let accept_result = {
            let inc = self.incoming.as_mut().unwrap();
            inc.dir = dir;
            inc.accept()
        };
        match accept_result {
            Ok(path) => {
                let snap = self.incoming.as_ref().map(|inc| {
                    recv_snapshot(
                        inc,
                        TransferState::Receiving,
                        0,
                        0.0,
                        self.path,
                        Some(path.clone()),
                        Some(t!("已接受，正在接收数据块", "Accepted; receiving chunks").into()),
                    )
                });
                if let Some(s) = snap {
                    self.events.emit(CoreEvent::Transfer(s));
                }
                let (name, empty) = self
                    .incoming
                    .as_ref()
                    .map(|i| (i.name.clone(), i.total_chunks == 0))
                    .unwrap_or_default();
                self.log(
                    LogLevel::Success,
                    tf!(
                        "已接受文件 {name}，保存到 {}",
                        "Accepted file {name}, saving to {}",
                        path.display()
                    ),
                );
                self.send_control(&ControlMsg::FileAccept { transfer_id }).await;
                if self.accept_rest
                    && self
                        .incoming
                        .as_ref()
                        .is_some_and(|inc| inc.batch_index >= inc.batch_total)
                {
                    self.accept_rest = false;
                }
                if empty {
                    if self.incoming.as_ref().is_some_and(|inc| inc.has_segments()) {
                        self.finish_segmented_incoming().await;
                    } else {
                        self.finish_incoming().await;
                    }
                }
            }
            Err(e) => {
                self.accept_rest = false;
                let (name, snap) = {
                    let Some(mut inc) = self.incoming.take() else { return };
                    let snap = recv_snapshot(
                        &inc,
                        TransferState::Failed,
                        0,
                        0.0,
                        self.path,
                        None,
                        Some(tf!(
                            "无法创建接收文件：{e}",
                            "Failed to create incoming file: {e}"
                        )),
                    );
                    inc.stage = IncomingStage::Done;
                    (inc.name, snap)
                };
                self.events.emit(CoreEvent::Transfer(snap));
                self.error(tf!(
                    "无法创建接收文件（{name}）：{e}",
                    "Failed to create incoming file ({name}): {e}"
                ));
                self.send_control(&ControlMsg::FileReject {
                    transfer_id,
                    reason: tf!(
                        "接收端无法创建文件：{e}",
                        "Receiver cannot create the file: {e}"
                    ),
                })
                .await;
            }
        }
    }

    async fn reject_offer(&mut self, transfer_id: u64) {
        let pending = matches!(
            &self.incoming,
            Some(inc) if inc.transfer_id == transfer_id && matches!(inc.stage, IncomingStage::Offered)
        );
        if !pending {
            return;
        }
        let Some(inc) = self.incoming.take() else { return };
        if self.rejected_offers.len() > 32 {
            self.rejected_offers.clear();
        }
        self.rejected_offers.insert(transfer_id);
        let path = self.path;
        let peer_name = self.peer_name();
        let snap = recv_snapshot(
            &inc,
            TransferState::Rejected,
            0,
            0.0,
            path,
            None,
            Some(
                t!(
                    "已拒绝对方的文件传输请求",
                    "Rejected the peer's file transfer request"
                )
                .into(),
            ),
        );
        let hist = recv_history(
            &inc,
            TransferState::Rejected,
            path,
            &peer_name,
            None,
            Some(t!("用户拒绝", "User rejected").into()),
        );
        self.events.emit(CoreEvent::Transfer(snap));
        self.events.emit(CoreEvent::History(hist));
        self.log(
            LogLevel::Info,
            tf!(
                "已拒绝接收文件 {}",
                "Rejected incoming file {}",
                inc.name
            ),
        );
        self.send_control(&ControlMsg::FileReject {
            transfer_id,
            reason: t!("对方拒绝接收", "Rejected by peer").into(),
        })
        .await;
    }

    async fn handle_offer(
        &mut self,
        transfer_id: u64,
        name: String,
        size: u64,
        chunk_size: u32,
        total_chunks: u32,
        hash: String,
        batch_index: u32,
        batch_total: u32,
        segment_chunks: Option<u32>,
        segment_count: Option<u32>,
        segment_root: Option<String>,
    ) {
        // Stale retransmission of an offer the user already rejected: answer the
        // rejection again so the sender stops, but do not show it as a new request.
        if self.rejected_offers.contains(&transfer_id) {
            self.send_control(&ControlMsg::FileReject {
                transfer_id,
                reason: t!("对方拒绝接收", "Rejected by peer").into(),
            })
            .await;
            return;
        }

        // Duplicate offer for the transfer we already know about.
        let mut superseded = false;
        if let Some(inc) = &self.incoming {
            if inc.transfer_id == transfer_id {
                match &inc.stage {
                    IncomingStage::Offered => {
                        if self.config.auto_accept || self.accept_rest {
                            self.accept_offer(transfer_id).await;
                        }
                        return;
                    }
                    IncomingStage::Receiving(_) => {
                        self.send_control(&ControlMsg::FileAccept { transfer_id }).await;
                        return;
                    }
                    IncomingStage::ResultPending { ok, message, .. } => {
                        let (ok, message) = (*ok, message.clone());
                        self.send_control(&ControlMsg::TransferResult {
                            transfer_id,
                            ok,
                            message,
                        })
                        .await;
                        return;
                    }
                    IncomingStage::Verifying | IncomingStage::Done => return,
                }
            } else if matches!(inc.stage, IncomingStage::Offered)
                && inc.batch_total == batch_total
                && batch_index > inc.batch_index
            {
                // A later file of the same batch arrives while an earlier offer is
                // still merely pending: the sender moved on (the earlier file was
                // rejected, cancelled or failed) and this is the offer to show.
                // Rejecting it as "busy" would make every following file fail too.
                superseded = true;
            } else if matches!(
                inc.stage,
                IncomingStage::Offered | IncomingStage::Receiving(_) | IncomingStage::Verifying
            ) {
                self.send_control(&ControlMsg::FileReject {
                    transfer_id,
                    reason: t!(
                        "接收端正在处理另一个传输",
                        "Receiver is busy with another transfer"
                    )
                    .into(),
                })
                .await;
                return;
            }
        }
        if superseded {
            self.incoming = None;
        }

        // Validate announced metadata.
        let expected_chunks = if size == 0 {
            0u64
        } else {
            (size + chunk_size as u64 - 1) / chunk_size.max(1) as u64
        };
        let valid = chunk_size > 0
            && chunk_size <= 1400
            && total_chunks as u64 == expected_chunks
            && total_chunks <= MAX_CHUNKS
            && hash.len() == 64
            && hash.bytes().all(|b| b.is_ascii_hexdigit())
            && (1..=1000).contains(&batch_total)
            && batch_index >= 1
            && batch_index <= batch_total;
        if !valid {
            self.log(
                LogLevel::Warn,
                t!(
                    "收到元数据非法的文件请求，已拒绝",
                    "Rejected a file request with invalid metadata"
                ),
            );
            self.send_control(&ControlMsg::FileReject {
                transfer_id,
                reason: t!("文件元数据非法", "Invalid file metadata").into(),
            })
            .await;
            return;
        }

        let dir = self.config.download_dir.clone();
        // Segment verification is optional: a peer that does not announce a
        // consistent layout simply falls back to hashing the whole file once
        // every chunk has been written.
        let segment_plan = match (segment_chunks, segment_count, segment_root) {
            (Some(seg_chunks), Some(count), Some(root)) if seg_chunks > 0 => {
                let expected = if total_chunks == 0 {
                    0
                } else {
                    total_chunks.div_ceil(seg_chunks)
                };
                match (count == expected, digest_from_hex(&root)) {
                    (true, Some(root)) => Some(SegmentPlan {
                        segment_chunks: seg_chunks,
                        count,
                        root,
                    }),
                    _ => {
                        self.log(
                            LogLevel::Warn,
                            t!(
                                "对端的分段校验信息不一致，回退为整文件校验",
                                "Peer segment verification info is inconsistent; falling back to whole-file verification"
                            ),
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        let inc = Incoming::new(
            transfer_id,
            name.clone(),
            size,
            chunk_size,
            total_chunks,
            hash,
            dir,
            batch_index,
            batch_total,
            segment_plan,
        );
        let peer_name = self.peer_name();
        let path = self.path;
        let batch_note = if batch_total > 1 {
            tf!(" · 第 {batch_index}/{batch_total} 个文件", " · file {batch_index}/{batch_total}")
        } else {
            String::new()
        };
        let snap = recv_snapshot(
            &inc,
            TransferState::WaitingAccept,
            0,
            0.0,
            path,
            None,
            Some(tf!(
                "{peer_name} 请求发送 {}（{}{batch_note}），等待你的确认",
                "{peer_name} wants to send {} ({}{batch_note}); waiting for your approval",
                name,
                format_bytes(size)
            )),
        );
        self.incoming = Some(inc);
        self.events.emit(CoreEvent::Transfer(snap));
        self.log(
            LogLevel::Info,
            tf!(
                "收到来自 {peer_name} 的文件请求：{name}（{}{batch_note}）",
                "File request from {peer_name}: {name} ({}{batch_note})",
                format_bytes(size)
            ),
        );
        if self.config.auto_accept || self.accept_rest {
            self.accept_offer(transfer_id).await;
        }
    }

    async fn handle_ack(&mut self, transfer_id: u64, seq: u32) {
        if let Some(out) = self.outgoing.as_mut() {
            if out.transfer_id == transfer_id {
                out.on_ack(seq);
            }
        }
    }

    async fn handle_data(&mut self, transfer_id: u64, seq: u32, payload: &[u8]) {
        let mut complete = false;
        let mut store_error: Option<String> = None;
        let mut accepted = false;
        let mut re_ack = false;
        let mut segmented = false;
        let mut corrupt: Option<(u32, u64)> = None;
        {
            let Some(inc) = self.incoming.as_mut() else { return };
            if inc.transfer_id != transfer_id {
                return;
            }
            if !matches!(&inc.stage, IncomingStage::Receiving(_)) {
                // Late duplicate chunks can keep arriving after the file has been
                // written: the sender missed some DataAck packets and is still
                // retransmitting. Re-acknowledge them so the sender can retire its
                // retransmission slots (and then consume our TransferResult).
                if matches!(
                    &inc.stage,
                    IncomingStage::ResultPending { .. } | IncomingStage::Done
                ) && seq < inc.total_chunks
                {
                    re_ack = true;
                } else {
                    return;
                }
            } else {
                let expected_len = chunk_len(inc.size, inc.chunk_size, seq);
                if seq >= inc.total_chunks || payload.len() != expected_len as usize {
                    tracing::debug!(seq, len = payload.len(), expected_len, "dropping malformed chunk");
                    return;
                }
                match inc.store_chunk(seq, payload) {
                    Ok(_new) => {
                        accepted = true;
                        if inc.has_segments() {
                            segmented = true;
                            // Test hook: damage the first chunk of one segment so
                            // the repair path runs end to end.
                            if !self.corrupted_once {
                                if let (Some(target), Some(seg)) =
                                    (self.config.corrupt_segment, inc.segment_of(seq))
                                {
                                    if let Some(plan) = inc.segment_plan {
                                        if seg == target && seq == target * plan.segment_chunks {
                                            corrupt = Some((
                                                seg,
                                                seq as u64 * inc.chunk_size as u64,
                                            ));
                                        }
                                    }
                                }
                            }
                        } else {
                            complete = inc.is_complete();
                        }
                    }
                    Err(e) => {
                        store_error =
                            Some(tf!("写入接收文件失败：{e}", "Failed to write incoming file: {e}"))
                    }
                }
            }
        }

        if let Some((segment, offset)) = corrupt {
            self.corrupted_once = true;
            if let Some(inc) = self.incoming.as_ref() {
                if let IncomingStage::Receiving(s) = &inc.stage {
                    let flipped = payload.first().copied().unwrap_or(0) ^ 0xff;
                    if let Err(e) = crate::util::write_all_at(&s.file, offset, &[flipped]) {
                        tracing::debug!(error = %e, "failed to inject corruption");
                    } else {
                        self.log(
                            LogLevel::Warn,
                            tf!(
                                "[测试] 已人为破坏分段 {segment} 的首个字节",
                                "[test] deliberately corrupted the first byte of segment {segment}"
                            ),
                        );
                    }
                }
            }
        }

        if let Some(err) = store_error {
            self.abort_incoming(TransferState::Failed, &err, true).await;
            self.error(err);
            return;
        }
        if accepted || re_ack {
            let ack = DataAck { transfer_id, seq };
            self.send_peer_packet(PacketKind::DataAck, &ack.encode()).await;
        }
        if segmented {
            self.pump_segment_jobs();
        } else if complete {
            self.finish_incoming().await;
        }
    }

    /// Start hashing every segment whose bytes are on disk and whose digest the
    /// sender already published. Jobs run off the event loop so a burst of
    /// completed segments never stalls the socket.
    fn pump_segment_jobs(&mut self) {
        let Some(inc) = self.incoming.as_mut() else {
            return;
        };
        if !inc.has_segments() {
            return;
        }
        let ready = inc.take_ready_segments(MAX_CONCURRENT_SEGMENT_JOBS);
        if ready.is_empty() {
            return;
        }
        let Some(save_path) = inc.save_path().map(|p| p.to_path_buf()) else {
            return;
        };
        let transfer_id = inc.transfer_id;
        for segment in ready {
            let (Some((offset, len)), Some(expected)) =
                (inc.segment_range(segment), inc.segment_digest(segment))
            else {
                continue;
            };
            let tx = self.bg_tx.clone();
            let path = save_path.clone();
            std::thread::spawn(move || {
                let result = verify_segment(&path, offset, len, &expected).map_err(|e| e.to_string());
                let _ = tx.send(PrepareOutcome::SegmentVerified {
                    transfer_id,
                    segment,
                    result,
                });
            });
        }
    }

    /// Apply the verdict of one segment verification job.
    async fn handle_segment_verified(
        &mut self,
        transfer_id: u64,
        segment: u32,
        result: Result<bool, String>,
    ) {
        let mut repair: Option<u32> = None;
        let mut done = false;
        let mut failure: Option<String> = None;
        let file_name = {
            let Some(inc) = self.incoming.as_mut() else {
                return;
            };
            if inc.transfer_id != transfer_id {
                return;
            }
            let name = inc.name.clone();
            match result {
                Err(e) => {
                    failure = Some(tf!(
                        "校验分段失败：{e}",
                        "Segment verification failed: {e}"
                    ))
                }
                Ok(ok) => match inc.apply_segment_result(segment, ok, MAX_SEGMENT_REPAIRS) {
                    Err(()) => {
                        failure = Some(tf!(
                            "分段 {segment} 连续校验失败，已超过 {MAX_SEGMENT_REPAIRS} 次修复上限",
                            "Segment {segment} repeatedly failed verification; exceeded the repair limit of {MAX_SEGMENT_REPAIRS}"
                        ))
                    }
                    Ok(()) => {
                        if !ok {
                            repair = Some(segment);
                        }
                        done = inc.all_segments_verified();
                    }
                },
            }
            name
        };

        if let Some(message) = failure {
            self.abort_incoming(TransferState::Failed, &message, true).await;
            self.error(format!("{file_name}：{message}"));
            return;
        }
        if let Some(segment) = repair {
            self.log(
                LogLevel::Warn,
                tf!(
                    "{file_name} 的分段 {segment} 校验失败，正在请求对端重传该分段",
                    "Segment {segment} of {file_name} failed verification; requesting retransmission"
                ),
            );
            self.send_repair_request(&[segment]).await;
            // Retransmitted chunks arrive through `handle_data`, which pumps
            // the verification jobs again.
        }
        // A finished job frees a slot: keep the queue moving even when no more
        // chunks are arriving.
        self.pump_segment_jobs();
        if done {
            self.finish_segmented_incoming().await;
        }
    }

    /// Ask the sender to transmit the given segments again.
    async fn send_repair_request(&mut self, segments: &[u32]) {
        let Some(inc) = self.incoming.as_mut() else {
            return;
        };
        let transfer_id = inc.transfer_id;
        inc.note_repair_request();
        for batch in segments.chunks(MAX_REPAIR_SEGMENTS_PER_MSG) {
            self.send_control(&ControlMsg::SegmentRepair {
                transfer_id,
                segments: batch.to_vec(),
            })
            .await;
        }
    }

    /// Finish a transfer whose segments were all verified one by one.
    ///
    /// The bytes were checked against the digests the sender published, so the
    /// only things left are the Merkle root over those digests (which proves
    /// the sender sent a consistent digest list), the file length and a flush
    /// to stable storage.
    async fn finish_segmented_incoming(&mut self) {
        let Some(mut inc) = self.incoming.take() else {
            return;
        };
        let transfer_id = inc.transfer_id;
        let path = self.path;
        let peer_name = self.peer_name();
        let save_path = inc.save_path().map(|p| p.to_path_buf());
        let file_name = inc.name.clone();

        let expected_root = inc.segment_plan.map(|p| p.root);
        let root_ok = expected_root.is_some() && inc.segment_root() == expected_root;
        let size_ok = save_path
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .is_some_and(|m| m.len() == inc.size);
        let sync_error = inc.sync().err();
        let segment_count = inc.segment_plan.map(|p| p.count).unwrap_or(0);

        let (ok, message) = if let Some(e) = sync_error {
            (false, tf!("写入磁盘失败：{e}", "Failed to write to disk: {e}"))
        } else if !size_ok {
            (
                false,
                t!(
                    "文件大小与请求不一致",
                    "File size does not match the request"
                )
                .to_string(),
            )
        } else if !root_ok {
            (
                false,
                t!(
                    "分段摘要与请求中的 Merkle 根不一致",
                    "Segment digests do not match the Merkle root in the request"
                )
                .to_string(),
            )
        } else {
            (
                true,
                tf!(
                    "BLAKE3 分段校验通过（{segment_count} 段，边收边校验）",
                    "BLAKE3 segment verification passed ({segment_count} segments, verified while receiving)"
                ),
            )
        };

        if !ok {
            if let Some(p) = &save_path {
                let _ = std::fs::remove_file(p);
            }
        }

        let now = Instant::now();
        inc.stage = IncomingStage::ResultPending {
            next_send_at: now + Duration::from_millis(450),
            deadline: now + Duration::from_secs(if ok { 12 } else { 6 }),
            ok,
            message: message.clone(),
        };
        let state = if ok {
            TransferState::Completed
        } else {
            TransferState::Failed
        };
        let kept = if ok { save_path.clone() } else { None };
        let snap = recv_snapshot(&inc, state, inc.size, 0.0, path, kept.clone(), Some(message.clone()));
        let hist = recv_history(&inc, state, path, &peer_name, kept, Some(message.clone()));
        self.incoming = Some(inc);
        self.events.emit(CoreEvent::Transfer(snap));
        self.events.emit(CoreEvent::History(hist));
        if ok {
            self.log(
                LogLevel::Success,
                tf!(
                    "文件接收完成并通过 BLAKE3 分段校验：{file_name} → {}",
                    "File received and BLAKE3 segment verification passed: {file_name} → {}",
                    save_path.map(|p| p.display().to_string()).unwrap_or_default()
                ),
            );
        } else {
            self.error(tf!(
                "文件 {file_name} 校验失败，已删除损坏文件：{message}",
                "Verification failed for {file_name}; corrupted file deleted: {message}"
            ));
        }
        self.send_control(&ControlMsg::TransferResult {
            transfer_id,
            ok,
            message,
        })
        .await;
    }

    /// Called when all chunks of the current incoming transfer have been written.
    async fn finish_incoming(&mut self) {
        let Some(mut inc) = self.incoming.take() else { return };
        let path = self.path;
        let saved_to = inc.save_path().map(|p| p.to_path_buf());
        let snap = recv_snapshot(
            &inc,
            TransferState::Verifying,
            inc.size,
            0.0,
            path,
            saved_to,
            Some(
                t!(
                    "全部数据块已接收，正在校验 BLAKE3...",
                    "All chunks received; verifying BLAKE3..."
                )
                .into(),
            ),
        );
        self.events.emit(CoreEvent::Transfer(snap));
        self.log(
            LogLevel::Info,
            tf!(
                "文件 {} 数据接收完毕，正在校验完整性...",
                "All data for {} received; verifying integrity...",
                inc.name
            ),
        );

        // Verify on a background thread: hashing a multi-gigabyte download
        // takes minutes and must not freeze the event loop.
        let transfer_id = inc.transfer_id;
        let Some((file_path, expected_hash, expected_size)) = inc.begin_verify_with_expectation()
        else {
            self.error(t!(
                "校验文件失败：传输状态异常",
                "File verification failed: unexpected transfer state"
            ));
            return;
        };
        // Keep the transfer visible as "verifying" while the hash runs.
        inc.stage = IncomingStage::Verifying;
        self.incoming = Some(inc);

        let tx = self.bg_tx.clone();
        std::thread::spawn(move || {
            let result = verify_file(&file_path, &expected_hash, expected_size)
                .map_err(|e| e.to_string());
            let _ = tx.send(PrepareOutcome::Verified { transfer_id, result });
        });
    }

    /// Apply the verdict of a background verification job.
    async fn finish_verification(
        &mut self,
        transfer_id: u64,
        result: Result<(bool, String), String>,
    ) {
        let Some(mut inc) = self.incoming.take() else { return };
        if inc.transfer_id != transfer_id {
            // The transfer was replaced meanwhile; keep the current one.
            self.incoming = Some(inc);
            return;
        }
        let path = self.path;
        let peer_name = self.peer_name();

        match result {
            Ok((true, message)) => {
                let now = Instant::now();
                let save_path = inc.save_path().map(|p| p.to_path_buf());
                inc.stage = IncomingStage::ResultPending {
                    next_send_at: now + Duration::from_millis(450),
                    deadline: now + Duration::from_secs(12),
                    ok: true,
                    message: message.clone(),
                };
                let snap = recv_snapshot(
                    &inc,
                    TransferState::Completed,
                    inc.size,
                    0.0,
                    path,
                    save_path.clone(),
                    Some(message.clone()),
                );
                let hist = recv_history(&inc, TransferState::Completed, path, &peer_name, save_path.clone(), Some(message.clone()));
                let file_name = inc.name.clone();
                self.incoming = Some(inc);
                self.events.emit(CoreEvent::Transfer(snap));
                self.events.emit(CoreEvent::History(hist));
                self.log(
                    LogLevel::Success,
                    tf!(
                        "文件接收完成并通过 BLAKE3 校验：{} → {}",
                        "File received and BLAKE3 verification passed: {} → {}",
                        file_name,
                        save_path.map(|p| p.display().to_string()).unwrap_or_default()
                    ),
                );
                self.send_control(&ControlMsg::TransferResult {
                    transfer_id,
                    ok: true,
                    message,
                })
                .await;
            }
            Ok((false, message)) => {
                let now = Instant::now();
                let snap = recv_snapshot(
                    &inc,
                    TransferState::Failed,
                    inc.size,
                    0.0,
                    path,
                    None,
                    Some(message.clone()),
                );
                let hist = recv_history(&inc, TransferState::Failed, path, &peer_name, None, Some(message.clone()));
                let file_name = inc.name.clone();
                self.events.emit(CoreEvent::Transfer(snap));
                self.events.emit(CoreEvent::History(hist));
                self.error(tf!(
                    "文件 {file_name} 校验失败，已删除损坏文件：{message}",
                    "Verification failed for {file_name}; corrupted file deleted: {message}"
                ));
                inc.stage = IncomingStage::ResultPending {
                    next_send_at: now + Duration::from_millis(450),
                    deadline: now + Duration::from_secs(6),
                    ok: false,
                    message: message.clone(),
                };
                self.incoming = Some(inc);
                self.send_control(&ControlMsg::TransferResult {
                    transfer_id,
                    ok: false,
                    message,
                })
                .await;
            }
            Err(e) => {
                let message = tf!("校验文件失败：{e}", "File verification failed: {e}");
                self.error(message.clone());
                self.send_control(&ControlMsg::TransferResult {
                    transfer_id,
                    ok: false,
                    message,
                })
                .await;
            }
        }
    }

    async fn handle_control(&mut self, msg: ControlMsg) {
        match msg {
            ControlMsg::FileOffer {
                transfer_id,
                name,
                size,
                chunk_size,
                total_chunks,
                hash,
                batch_index,
                batch_total,
                segment_chunks,
                segment_count,
                segment_root,
            } => {
                self.handle_offer(
                    transfer_id,
                    name,
                    size,
                    chunk_size,
                    total_chunks,
                    hash,
                    batch_index,
                    batch_total,
                    segment_chunks,
                    segment_count,
                    segment_root,
                )
                .await;
            }
            ControlMsg::FileAccept { transfer_id } => {
                let path = self.path;
                let mut emit: Option<TransferSnapshot> = None;
                let mut log_msg: Option<(LogLevel, String)> = None;
                let mut is_empty = false;
                if let Some(out) = self.outgoing.as_mut() {
                    if out.transfer_id == transfer_id && matches!(out.stage, SendStage::Offering { .. }) {
                        if out.total_chunks == 0 {
                            out.stage = SendStage::AwaitingResult {
                                deadline: Instant::now() + verify_timeout(out.size),
                            };
                            emit = Some(send_snapshot(
                                out,
                                TransferState::Verifying,
                                0,
                                0.0,
                                path,
                                Some(
                                    t!(
                                        "空文件已确认，等待接收端校验...",
                                        "Empty file accepted; waiting for receiver verification..."
                                    )
                                    .into(),
                                ),
                            ));
                            log_msg = Some((
                                LogLevel::Info,
                                t!(
                                    "对方已接受（空文件），等待校验结果",
                                    "Peer accepted the empty file; waiting for verification result"
                                )
                                .into(),
                            ));
                            is_empty = true;
                        } else {
                            out.begin_streaming();
                            emit = Some(send_snapshot(
                                out,
                                TransferState::Sending,
                                0,
                                0.0,
                                path,
                                Some(
                                    t!(
                                        "对端已接受，开始发送数据块",
                                        "Peer accepted; sending chunks"
                                    )
                                    .into(),
                                ),
                            ));
                            log_msg = Some((
                                LogLevel::Success,
                                tf!(
                                    "对方已接受文件 {}，开始发送...",
                                    "Peer accepted file {}; sending...",
                                    out.name
                                ),
                            ));
                        }
                    }
                }
                if let Some(s) = emit {
                    self.events.emit(CoreEvent::Transfer(s));
                }
                if let Some((lvl, text)) = log_msg {
                    self.log(lvl, text);
                }
                let _ = is_empty;
            }
            ControlMsg::FileReject { transfer_id, reason } => {
                let should = matches!(
                    &self.outgoing,
                    Some(out) if out.transfer_id == transfer_id && matches!(out.stage, SendStage::Offering { .. })
                );
                if should {
                    self.abort_outgoing(
                        TransferState::Rejected,
                        &tf!("对方拒绝接收：{reason}", "Rejected by peer: {reason}"),
                        false,
                    )
                    .await;
                    self.advance_batch().await;
                }
            }
            ControlMsg::TransferResult {
                transfer_id,
                ok,
                message,
            } => {
                let path = self.path;
                let peer_name = self.peer_name();
                let mut emit = None;
                let mut hist = None;
                let mut log = None;
                let mut clear = false;
                let mut ack_result = false;
                let mut next_in_batch = false;
                let mut stop_batch = false;
                if let Some(out) = self.outgoing.as_ref() {
                    // A TransferResult can only be produced by the receiver after it has
                    // received and verified every chunk, so a matching result for a transfer
                    // that is already streaming is authoritative even when trailing DataAck
                    // packets were lost (common over lossy relay/direct paths). Accepting it
                    // avoids a deadlock where the receiver already completed and stopped
                    // acknowledging retransmitted chunks while the sender waits for all ACKs.
                    let ready_for_result = matches!(
                        out.stage,
                        SendStage::Streaming(_)
                            | SendStage::AwaitingResult { .. }
                            | SendStage::Repairing(_)
                    );
                    if out.transfer_id == transfer_id && ready_for_result {
                        ack_result = true;
                        let state = if ok { TransferState::Completed } else { TransferState::Failed };
                        emit = Some(send_snapshot(out, state, out.size, 0.0, path, Some(message.clone())));
                        hist = Some(send_history(out, state, path, &peer_name, Some(message.clone())));
                        log = Some((
                            if ok { LogLevel::Success } else { LogLevel::Error },
                            if ok {
                                tf!(
                                    "文件发送完成，对方 BLAKE3 校验通过：{}（{}）",
                                    "File sent; peer BLAKE3 verification passed: {} ({})",
                                    out.name,
                                    format_bytes(out.size)
                                )
                            } else {
                                tf!("对方校验失败：{message}", "Peer verification failed: {message}")
                            },
                        ));
                        clear = true;
                        if ok {
                            next_in_batch = true;
                        } else {
                            stop_batch = true;
                        }
                    }
                } else {
                    // No outgoing transfer in progress: this is a duplicate result whose
                    // original TransferAck was lost. Acknowledge again so the receiver settles.
                    ack_result = true;
                }
                if let Some(s) = emit {
                    self.events.emit(CoreEvent::Transfer(s));
                }
                if let Some(h) = hist {
                    self.events.emit(CoreEvent::History(h));
                }
                if let Some((lvl, text)) = log {
                    self.log(lvl, text);
                }
                if clear {
                    self.outgoing = None;
                }
                if ack_result {
                    self.send_control(&ControlMsg::TransferAck { transfer_id }).await;
                }
                if next_in_batch {
                    self.advance_batch().await;
                } else if stop_batch {
                    self.abandon_batch(t!(
                        "当前文件校验/发送失败",
                        "Current file verification/send failed"
                    ));
                }
            }
            ControlMsg::TransferAck { transfer_id } => {
                if let Some(inc) = self.incoming.as_mut() {
                    if inc.transfer_id == transfer_id && matches!(inc.stage, IncomingStage::ResultPending { .. }) {
                        inc.stage = IncomingStage::Done;
                    }
                }
            }
            ControlMsg::Cancel { transfer_id, reason } => {
                if self.active_outgoing() && self.outgoing.as_ref().is_some_and(|o| o.transfer_id == transfer_id) {
                    self.abort_outgoing(
                        TransferState::Canceled,
                        &tf!("对方取消传输：{reason}", "Canceled by peer: {reason}"),
                        false,
                    )
                    .await;
                    self.abandon_batch(t!(
                        "对方取消了传输",
                        "The peer canceled the transfer"
                    ));
                    return;
                }
                if self.incoming.as_ref().is_some_and(|i| i.transfer_id == transfer_id) && self.active_incoming() {
                    self.abort_incoming(
                        TransferState::Canceled,
                        &tf!("对方取消传输：{reason}", "Canceled by peer: {reason}"),
                        false,
                    )
                    .await;
                }
            }
            ControlMsg::SegmentDigestsRequest {
                transfer_id,
                first,
                count,
            } => {
                // Collect the answers first: `send_control` needs `&mut self`.
                let batches: Vec<(u32, Vec<String>)> = {
                    let Some(out) = self.outgoing.as_ref() else {
                        return;
                    };
                    if out.transfer_id != transfer_id || out.segment_count == 0 {
                        return;
                    }
                    let end = first.saturating_add(count).min(out.segment_count);
                    let mut batches = Vec::new();
                    let mut seg = first;
                    while seg < end {
                        let stop = (seg + MAX_DIGESTS_PER_MSG).min(end);
                        let digests: Vec<String> = (seg..stop)
                            .filter_map(|s| out.segment_digests.get(s as usize).map(digest_to_hex))
                            .collect();
                        if digests.is_empty() {
                            break;
                        }
                        batches.push((seg, digests));
                        seg = stop;
                    }
                    batches
                };
                for (first, digests) in batches {
                    self.send_control(&ControlMsg::SegmentDigests {
                        transfer_id,
                        first,
                        digests,
                    })
                    .await;
                }
            }
            ControlMsg::SegmentDigests {
                transfer_id,
                first,
                digests,
            } => {
                let Some(inc) = self.incoming.as_mut() else {
                    return;
                };
                if inc.transfer_id != transfer_id {
                    return;
                }
                for (i, hex) in digests.iter().enumerate() {
                    let Some(raw) = digest_from_hex(hex) else {
                        continue;
                    };
                    inc.set_segment_digest(first.saturating_add(i as u32), raw);
                }
                self.pump_segment_jobs();
            }
            ControlMsg::SegmentRepair {
                transfer_id,
                segments,
            } => {
                let path = self.path;
                let mut emit: Option<TransferSnapshot> = None;
                let mut log_msg: Option<(LogLevel, String)> = None;
                if let Some(out) = self.outgoing.as_mut() {
                    if out.transfer_id != transfer_id {
                        return;
                    }
                    if !matches!(
                        out.stage,
                        SendStage::AwaitingResult { .. } | SendStage::Repairing(_)
                    ) {
                        return;
                    }
                    let valid: Vec<u32> = segments
                        .into_iter()
                        .filter(|s| *s < out.segment_count)
                        .collect();
                    if valid.is_empty() {
                        return;
                    }
                    let deadline = Instant::now() + verify_timeout(out.size);
                    out.begin_repair(&valid, deadline);
                    emit = Some(send_snapshot(
                        out,
                        TransferState::Sending,
                        out.size,
                        0.0,
                        path,
                        Some(tf!(
                            "对端请求重传 {} 个损坏分段",
                            "Peer requested retransmission of {} corrupted segment(s)",
                            valid.len()
                        )),
                    ));
                    log_msg = Some((
                        LogLevel::Warn,
                        tf!(
                            "对端校验发现损坏分段，正在重传 {} 个分段",
                            "Peer verification found corrupted segments; retransmitting {} segment(s)",
                            valid.len()
                        ),
                    ));
                }
                if let Some(s) = emit {
                    self.events.emit(CoreEvent::Transfer(s));
                }
                if let Some((lvl, text)) = log_msg {
                    self.log(lvl, text);
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Periodic timer
    // -----------------------------------------------------------------------

    /// Keep the signaling connection alive and detect a dead link.
    ///
    /// The signaling WebSocket is idle while the engine waits for a peer and
    /// while a large file is checksummed. NATs and cloud gateways drop idle
    /// TCP connections after a few minutes, which surfaced as `os error 10054`
    /// right after a multi-gigabyte checksum. A protocol-level Ping keeps the
    /// path warm, and a missing Pong proves the link is gone.
    async fn tick_heartbeat(&mut self, now: Instant) {
        if now.duration_since(self.last_ping_at) >= SIGNALING_PING_INTERVAL {
            self.last_ping_at = now;
            match self.ws_tx.send(Message::Ping(PING_PAYLOAD.to_vec().into())).await {
                Ok(()) => {}
                Err(e) => {
                    // The socket is already gone; the read side will report it.
                    tracing::debug!(error = %e, "signaling heartbeat send failed");
                    return;
                }
            }
        }
        // Only enforce the timeout once the server proved it speaks the
        // heartbeat protocol; older servers are simply not checked.
        if self.pong_seen && now.duration_since(self.last_pong_at) >= SIGNALING_PONG_TIMEOUT {
            self.fatal = Some(
                t!(
                    "信令心跳超时，连接可能已断开",
                    "Signaling heartbeat timed out; the connection may be down"
                )
                .into(),
            );
        }
    }

    async fn tick(&mut self) {
        let now = Instant::now();
        self.tick_heartbeat(now).await;
        match self.phase.clone() {
            ConnectionPhase::ExchangingCandidates => {
                if self.candidates_deadline.is_some_and(|d| now >= d) {
                    self.log(
                        LogLevel::Warn,
                        t!(
                            "等待对端候选地址超时",
                            "Timed out waiting for peer candidate addresses"
                        ),
                    );
                    self.request_relay(RelayReason::PunchTimeout).await;
                }
            }
            ConnectionPhase::Punching => {
                if self.direct_deadline.is_some_and(|d| now >= d) {
                    self.log(
                        LogLevel::Warn,
                        t!(
                            "UDP 打洞超时，未收到对端确认",
                            "UDP punching timed out without peer confirmation"
                        ),
                    );
                    self.request_relay(RelayReason::PunchTimeout).await;
                } else {
                    self.tick_punch().await;
                }
            }
            ConnectionPhase::RelayRequested { .. } => {
                if self.relay_req_deadline.is_some_and(|d| now >= d) {
                    self.fail_connection(t!(
                        "申请 TURN 中继超时，服务器未返回中继地址",
                        "TURN relay request timed out; the server returned no relay address"
                    ))
                    .await;
                } else if self
                    .last_relay_req_at
                    .is_none_or(|t| now.duration_since(t) >= Duration::from_millis(1200))
                {
                    self.last_relay_req_at = Some(now);
                    if let Some(to) = self.peer.as_ref().map(|p| p.id) {
                        self.ws_send(&ClientMsg::AllocateRelay { to }).await;
                    }
                }
            }
            ConnectionPhase::RelayConnecting { .. } => {
                if self.relay_bind_deadline.is_some_and(|d| now >= d) {
                    self.fail_connection(t!(
                        "TURN 中继连接超时，无法通过中继与对端会合",
                        "TURN relay connection timed out; could not meet the peer via relay"
                    ))
                    .await;
                } else if self
                    .last_relay_bind_at
                    .is_none_or(|t| now.duration_since(t) >= Duration::from_millis(160))
                {
                    self.last_relay_bind_at = Some(now);
                    self.send_relay_bind().await;
                }
            }
            ConnectionPhase::DirectConnected { .. } | ConnectionPhase::RelayConnected { .. } => {
                if self
                    .last_keepalive_at
                    .is_none_or(|t| now.duration_since(t) >= Duration::from_millis(1500))
                {
                    self.last_keepalive_at = Some(now);
                    self.send_peer_packet(PacketKind::Keepalive, &[]).await;
                }
            }
            _ => {}
        }

        self.tick_outgoing(now).await;
        self.tick_incoming(now).await;
    }

    async fn tick_outgoing(&mut self, now: Instant) {
        let ticks = match self.outgoing.as_mut() {
            Some(out) => out.tick(
                now,
                Duration::from_millis(280),
                Duration::from_millis(100),
                verify_timeout(out.size),
            ),
            None => return,
        };
        for t in ticks {
            match t {
                SendTick::OfferReady => self.send_offer().await,
                SendTick::OfferTimeout => {
                    self.abort_outgoing(
                        TransferState::Failed,
                        t!(
                            "等待对方接收文件超时",
                            "Timed out waiting for the peer to accept the file"
                        ),
                        true,
                    )
                    .await;
                    self.abandon_batch(t!(
                        "等待对方接收文件超时",
                        "Timed out waiting for the peer to accept the file"
                    ));
                }
                SendTick::Chunks(seqs) => self.send_chunks(seqs).await,
                SendTick::RepairDone => {
                    let snap = self.outgoing.as_ref().map(|out| {
                        send_snapshot(
                            out,
                            TransferState::Verifying,
                            out.size,
                            0.0,
                            self.path,
                            Some(
                                t!(
                                    "损坏分段已重传完毕，等待接收端校验...",
                                    "Corrupted segments retransmitted; waiting for receiver verification..."
                                )
                                .into(),
                            ),
                        )
                    });
                    if let Some(s) = snap {
                        self.events.emit(CoreEvent::Transfer(s));
                    }
                    self.log(
                        LogLevel::Info,
                        t!(
                            "损坏分段已重传完毕，等待接收端校验结果",
                            "Corrupted segments retransmitted; waiting for receiver verification result"
                        ),
                    );
                }
                SendTick::AllAcked(size) => {
                    let snap = self.outgoing.as_ref().map(|out| {
                        send_snapshot(
                            out,
                            TransferState::Verifying,
                            size,
                            0.0,
                            self.path,
                            Some(
                                t!(
                                    "全部数据块已确认，等待接收端 BLAKE3 校验...",
                                    "All chunks acknowledged; waiting for receiver BLAKE3 verification..."
                                )
                                .into(),
                            ),
                        )
                    });
                    if let Some(s) = snap {
                        self.events.emit(CoreEvent::Transfer(s));
                    }
                    self.log(
                        LogLevel::Info,
                        t!(
                            "文件数据已全部送达，等待接收端校验",
                            "All file data delivered; waiting for receiver verification"
                        ),
                    );
                }
                SendTick::ResultTimeout => {
                    self.abort_outgoing(
                        TransferState::Failed,
                        t!(
                            "等待接收端校验结果超时",
                            "Timed out waiting for receiver verification result"
                        ),
                        false,
                    )
                    .await;
                    self.abandon_batch(t!(
                        "等待接收端校验结果超时",
                        "Timed out waiting for receiver verification result"
                    ));
                }
                SendTick::Progress { bytes, speed } => {
                    let snap = self.outgoing.as_ref().map(|out| {
                        send_snapshot(
                            out,
                            TransferState::Sending,
                            bytes,
                            speed,
                            self.path,
                            Some(t!("正在发送数据块", "Sending chunks").into()),
                        )
                    });
                    if let Some(s) = snap {
                        self.events.emit(CoreEvent::Transfer(s));
                    }
                }
            }
        }
    }

    async fn tick_incoming(&mut self, now: Instant) {
        let ticks = match self.incoming.as_mut() {
            Some(inc) => inc.tick(now, Duration::from_millis(100)),
            None => return,
        };
        for t in ticks {
            match t {
                RecvTick::Progress { bytes, speed } => {
                    let path = self.path;
                    let snap = self.incoming.as_ref().map(|inc| {
                        recv_snapshot(
                            inc,
                            TransferState::Receiving,
                            bytes,
                            speed,
                            path,
                            inc.save_path().map(|p| p.to_path_buf()),
                            Some(t!("正在接收数据块", "Receiving chunks").into()),
                        )
                    });
                    if let Some(s) = snap {
                        self.events.emit(CoreEvent::Transfer(s));
                    }
                }
                RecvTick::ResendResult { ok, message } => {
                    let Some(transfer_id) = self.incoming.as_ref().map(|i| i.transfer_id) else { return };
                    self.send_control(&ControlMsg::TransferResult {
                        transfer_id,
                        ok,
                        message,
                    })
                    .await;
                }
                RecvTick::ResultSettled => {}
            }
        }

        // Control messages travel over UDP without retransmission, so the
        // digest pulls and repair requests are repeated until they are answered.
        let mut digest_request: Option<(u32, u32)> = None;
        let mut repair_segments: Vec<u32> = Vec::new();
        {
            let Some(inc) = self.incoming.as_mut() else {
                return;
            };
            if inc.has_segments() && matches!(inc.stage, IncomingStage::Receiving(_)) {
                let digest_due = inc
                    .last_digest_request_at()
                    .is_none_or(|t| now.duration_since(t) >= DIGEST_REQUEST_INTERVAL);
                if digest_due {
                    digest_request = inc.missing_digest_request(DIGEST_REQUEST_WINDOW);
                }
                let repair_due = inc
                    .last_repair_request_at()
                    .is_none_or(|t| now.duration_since(t) >= REPAIR_REQUEST_INTERVAL);
                if repair_due {
                    repair_segments = inc.segments_awaiting_repair();
                }
            }
        }
        self.pump_segment_jobs();
        if let Some((first, count)) = digest_request {
            if let Some(transfer_id) = self.incoming.as_ref().map(|i| i.transfer_id) {
                self.send_control(&ControlMsg::SegmentDigestsRequest {
                    transfer_id,
                    first,
                    count,
                })
                .await;
            }
        }
        if !repair_segments.is_empty() {
            self.send_repair_request(&repair_segments).await;
        }
    }
}
