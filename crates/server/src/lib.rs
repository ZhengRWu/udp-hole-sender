//! Signaling + NAT probe + TURN-style UDP relay server.
//!
//! Three services live in one process:
//!
//! 1. **Signaling** (WebSocket, `/ws`): pairs peers in 6-character rooms and
//!    relays candidate information.
//! 2. **NAT probe** (UDP, four sockets): a tiny STUN-like service answering
//!    from a primary address, an alternate IP and an alternate port so clients
//!    can classify their NAT into the four classic types.
//! 3. **Relay** (UDP): a TURN-like fallback that forwards already-encapsulated
//!    UHP1 datagrams between the two bound endpoints of a relay session.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use punch_proto::signal::error_code as ec;
use punch_proto::{
    build_packet, ClientMsg, NatConfig, NatType, PacketKind, PeerInfo, ProbeMode, ProbeRequest,
    ProbeResponse, ServerMsg, HEADER_LEN, MAX_DATAGRAM,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// Configuration for a server instance. Ports may be 0 to let the OS choose,
/// except `stun_port`/`stun_alt_port` which must be known in advance because
/// the alternate-IP sockets reuse the very same port numbers.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// IP the sockets bind to (e.g. `127.0.0.1`, a LAN IP, or `0.0.0.0`).
    pub host: IpAddr,
    /// IP advertised to clients (public IP, or `127.0.0.1` for local tests).
    pub advertise_ip: IpAddr,
    pub signaling_port: u16,
    pub stun_port: u16,
    pub stun_alt_port: u16,
    pub relay_port: u16,
    /// Optional second IP used to tell Full Cone from Restricted / Port-Restricted.
    pub alt_ip: Option<IpAddr>,
}

impl ServerConfig {
    pub fn local_default() -> Self {
        Self {
            host: IpAddr::from([127, 0, 0, 1]),
            advertise_ip: IpAddr::from([127, 0, 0, 1]),
            signaling_port: 9700,
            stun_port: 9700,
            stun_alt_port: 9701,
            relay_port: 9710,
            alt_ip: Some(IpAddr::from([127, 0, 0, 2])),
        }
    }
}

/// Addresses actually bound by [`spawn`], useful for tests and startup logs.
#[derive(Clone, Debug)]
pub struct BoundAddrs {
    pub signaling: SocketAddr,
    pub ws_url: String,
    pub relay: SocketAddr,
    pub nat_config: NatConfig,
}

/// Handle that stops all server tasks when dropped or shut down explicitly.
pub struct ServerHandle {
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl ServerHandle {
    pub fn shutdown(mut self) {
        let _ = self.shutdown.send(true);
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

#[derive(Clone)]
struct AppState {
    rooms: Arc<Mutex<HashMap<String, Room>>>,
    relay: Arc<RelayShared>,
    nat_config: NatConfig,
}

struct RelayShared {
    socket: Arc<UdpSocket>,
    sessions: Mutex<HashMap<u64, RelaySession>>,
    advertised: SocketAddr,
}

struct RelaySession {
    token: u64,
    peers: [RelayPeer; 2],
    last_activity: Instant,
}

#[derive(Clone, Copy)]
struct RelayPeer {
    peer_id: u64,
    endpoint: Option<SocketAddr>,
    bound: bool,
}

struct Room {
    host: Member,
    guest: Option<Member>,
    relay: Option<RelayAllocation>,
}

#[derive(Clone)]
struct Member {
    peer_id: u64,
    name: String,
    nat: NatType,
    public_addr: Option<SocketAddr>,
    tx: mpsc::UnboundedSender<ServerMsg>,
}

impl Member {
    fn info(&self) -> PeerInfo {
        PeerInfo {
            id: self.peer_id,
            name: self.name.clone(),
            nat: self.nat,
            public_addr: self.public_addr,
        }
    }
}

#[derive(Clone, Copy)]
struct RelayAllocation {
    session_id: u64,
    token: u64,
    peer_ids: [u64; 2],
}

/// Start all server services. Returns once every socket is bound.
pub async fn spawn(config: ServerConfig) -> anyhow::Result<(ServerHandle, BoundAddrs)> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();

    // ---- Relay socket -----------------------------------------------------
    let relay_socket = Arc::new(UdpSocket::bind(SocketAddr::new(config.host, config.relay_port)).await?);
    let relay_port = relay_socket.local_addr()?.port();
    let relay_advertised = SocketAddr::new(config.advertise_ip, relay_port);
    let relay_shared = Arc::new(RelayShared {
        socket: Arc::clone(&relay_socket),
        sessions: Mutex::new(HashMap::new()),
        advertised: relay_advertised,
    });

    // ---- NAT probe sockets ------------------------------------------------
    let primary = UdpSocket::bind(SocketAddr::new(config.host, config.stun_port)).await?;
    let alt_port_sock = UdpSocket::bind(SocketAddr::new(config.host, config.stun_alt_port)).await?;
    let stun_port = primary.local_addr()?.port();
    let alt_port = alt_port_sock.local_addr()?.port();

    let mut alt_ip_sock = None;
    let mut alt_both_sock = None;
    if let Some(alt_ip) = config.alt_ip {
        let a = UdpSocket::bind(SocketAddr::new(alt_ip, stun_port)).await;
        let b = UdpSocket::bind(SocketAddr::new(alt_ip, alt_port)).await;
        match (a, b) {
            (Ok(a), Ok(b)) => {
                alt_ip_sock = Some(a);
                alt_both_sock = Some(b);
            }
            (Err(e), _) | (_, Err(e)) => {
                warn!(
                    %alt_ip, stun_port, alt_port, error = %e,
                    "could not bind alternate-IP sockets; Full Cone NATs will be classified conservatively"
                );
            }
        }
    }
    let alt_ip_available = alt_ip_sock.is_some();

    let nat_config = NatConfig {
        primary: SocketAddr::new(config.advertise_ip, stun_port),
        alt_ip: alt_ip_sock
            .as_ref()
            .map(|_| SocketAddr::new(config.alt_ip.unwrap(), stun_port)),
        alt_port: SocketAddr::new(config.advertise_ip, alt_port),
        alt_both: alt_both_sock
            .as_ref()
            .map(|_| SocketAddr::new(config.alt_ip.unwrap(), alt_port)),
        alt_ip_available,
    };

    let (alt_ip_tx, alt_ip_rx) = if alt_ip_available {
        let (tx, rx) = mpsc::unbounded_channel();
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let (alt_port_tx, alt_port_rx) = mpsc::unbounded_channel();

    tasks.push(tokio::spawn(stun_task(
        primary,
        StunRole::Primary,
        alt_ip_available,
        alt_ip_tx.clone(),
        Some(alt_port_tx.clone()),
        None,
    )));
    tasks.push(tokio::spawn(stun_task(
        alt_port_sock,
        StunRole::AltPort,
        alt_ip_available,
        None,
        None,
        Some(alt_port_rx),
    )));
    if let Some(sock) = alt_ip_sock {
        tasks.push(tokio::spawn(stun_task(
            sock,
            StunRole::AltIp,
            alt_ip_available,
            None,
            None,
            Some(alt_ip_rx.unwrap()),
        )));
    }
    if let Some(sock) = alt_both_sock {
        tasks.push(tokio::spawn(stun_task(
            sock,
            StunRole::AltBoth,
            alt_ip_available,
            None,
            None,
            None,
        )));
    }

    // ---- Relay task -------------------------------------------------------
    tasks.push(tokio::spawn(relay_task(
        Arc::clone(&relay_shared),
        shutdown_rx.clone(),
    )));

    // ---- Signaling server -------------------------------------------------
    let state = AppState {
        rooms: Arc::new(Mutex::new(HashMap::new())),
        relay: Arc::clone(&relay_shared),
        nat_config: nat_config.clone(),
    };
    let listener = TcpListener::bind(SocketAddr::new(config.host, config.signaling_port)).await?;
    let signaling = listener.local_addr()?;
    let app = Router::new()
        .route("/ws", get(ws_handler))
        .route("/health", get(health))
        .with_state(state.clone());
    let mut serve_shutdown = shutdown_rx.clone();
    tasks.push(tokio::spawn(async move {
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = serve_shutdown.changed().await;
            })
            .await;
        if let Err(e) = result {
            warn!(error = %e, "signaling server stopped");
        }
    }));

    let ws_url = format!("ws://{}:{}/ws", config.advertise_ip, signaling.port());
    let bound = BoundAddrs {
        signaling,
        ws_url,
        relay: relay_advertised,
        nat_config,
    };
    info!(
        signaling = %bound.signaling,
        relay = %bound.relay,
        stun_primary = %bound.nat_config.primary,
        alt_ip = ?bound.nat_config.alt_ip,
        alt_port = %bound.nat_config.alt_port,
        "punchd ready"
    );

    Ok((
        ServerHandle {
            shutdown: shutdown_tx,
            tasks,
        },
        bound,
    ))
}

async fn health() -> &'static str {
    "ok"
}

// ===========================================================================
// NAT probe tasks
// ===========================================================================

#[derive(Clone, Copy, PartialEq, Eq)]
enum StunRole {
    Primary,
    AltPort,
    AltIp,
    AltBoth,
}

struct AltReply {
    client: SocketAddr,
    txid: u64,
    mode: ProbeMode,
}

async fn recv_opt<T>(rx: &mut Option<mpsc::UnboundedReceiver<T>>) -> Option<T> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn stun_task(
    socket: UdpSocket,
    role: StunRole,
    alt_ip_available: bool,
    alt_ip_tx: Option<mpsc::UnboundedSender<AltReply>>,
    alt_port_tx: Option<mpsc::UnboundedSender<AltReply>>,
    mut alt_rx: Option<mpsc::UnboundedReceiver<AltReply>>,
) {
    let mut buf = [0u8; 256];
    loop {
        tokio::select! {
            res = socket.recv_from(&mut buf) => {
                let Ok((n, src)) = res else { continue };
                let Some(req) = ProbeRequest::decode(&buf[..n]) else { continue };
                match req.mode {
                    ProbeMode::Direct => {
                        let resp = ProbeResponse {
                            mode: ProbeMode::Direct,
                            txid: req.txid,
                            observed: src,
                            alt_ip_available,
                        }
                        .encode();
                        let _ = socket.send_to(&resp, src).await;
                    }
                    ProbeMode::ReplyAltIp => {
                        // Only the primary socket forwards alternate replies.
                        if role == StunRole::Primary {
                            if let Some(tx) = &alt_ip_tx {
                                let _ = tx.send(AltReply { client: src, txid: req.txid, mode: ProbeMode::ReplyAltIp });
                            }
                        }
                    }
                    ProbeMode::ReplyAltPort => {
                        if role == StunRole::Primary {
                            if let Some(tx) = &alt_port_tx {
                                let _ = tx.send(AltReply { client: src, txid: req.txid, mode: ProbeMode::ReplyAltPort });
                            }
                        }
                    }
                }
            }
            Some(reply) = recv_opt(&mut alt_rx) => {
                let resp = ProbeResponse {
                    mode: reply.mode,
                    txid: reply.txid,
                    observed: reply.client,
                    alt_ip_available,
                }
                .encode();
                let _ = socket.send_to(&resp, reply.client).await;
            }
        }
    }
}

// ===========================================================================
// Relay task
// ===========================================================================

async fn relay_task(shared: Arc<RelayShared>, mut shutdown: watch::Receiver<bool>) {
    let mut buf = vec![0u8; MAX_DATAGRAM];
    let mut sweep = tokio::time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
            _ = sweep.tick() => {
                let now = Instant::now();
                let mut sessions = shared.sessions.lock().unwrap();
                sessions.retain(|_, s| now.duration_since(s.last_activity) < Duration::from_secs(90));
            }
            res = shared.socket.recv_from(&mut buf) => {
                let Ok((n, src)) = res else { continue };
                let Some(header) = punch_proto::decode_header(&buf[..n]) else { continue };
                let mut outgoing: Vec<(Vec<u8>, SocketAddr)> = Vec::new();
                {
                    let mut sessions = shared.sessions.lock().unwrap();
                    let Some(session) = sessions.get_mut(&header.session_id) else { continue };
                    if session.token != header.token {
                        debug!(from = header.from, "relay: bad token");
                        continue;
                    }
                    let Some(idx) = session.peers.iter().position(|p| p.peer_id == header.from) else {
                        debug!(from = header.from, "relay: unknown peer");
                        continue;
                    };
                    let other = 1 - idx;
                    session.last_activity = Instant::now();
                    session.peers[idx].endpoint = Some(src);
                    session.peers[idx].bound = true;

                    match header.kind {
                        PacketKind::RelayBind => {
                            let peer_bound = session.peers[other].bound;
                            outgoing.push((
                                build_packet(PacketKind::RelayBindOk, header.session_id, header.token, header.from, &[peer_bound as u8]),
                                src,
                            ));
                            if peer_bound {
                                if let Some(other_ep) = session.peers[other].endpoint {
                                    outgoing.push((
                                        build_packet(PacketKind::RelayPeerReady, header.session_id, header.token, header.from, &[]),
                                        other_ep,
                                    ));
                                }
                            }
                        }
                        PacketKind::RelayKeepalive => {
                            // Binding refreshed; nothing to answer.
                        }
                        PacketKind::RelayData => {
                            if session.peers[other].bound {
                                if let Some(other_ep) = session.peers[other].endpoint {
                                    let inner = &buf[HEADER_LEN..n];
                                    let fwd = build_packet(
                                        PacketKind::RelayData,
                                        header.session_id,
                                        header.token,
                                        header.from,
                                        inner,
                                    );
                                    outgoing.push((fwd, other_ep));
                                }
                            }
                        }
                        _ => {}
                    }
                }
                for (packet, dst) in outgoing {
                    if let Err(e) = shared.socket.send_to(&packet, dst).await {
                        debug!(%dst, error = %e, "relay send failed");
                    }
                }
            }
        }
    }
}

// ===========================================================================
// WebSocket signaling
// ===========================================================================

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

struct Conn {
    peer_id: u64,
    tx: mpsc::UnboundedSender<ServerMsg>,
    room: Option<String>,
    name: String,
}

fn random_nonzero() -> u64 {
    loop {
        let v = rand::random::<u64>();
        if v != 0 {
            return v;
        }
    }
}

async fn handle_ws(socket: WebSocket, state: AppState) {
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ServerMsg>();
    let peer_id = random_nonzero();
    let suffix = format!("{:04X}", peer_id & 0xFFFF);
    let mut conn = Conn {
        peer_id,
        tx: tx.clone(),
        room: None,
        name: String::new(),
    };
    let _ = tx.send(ServerMsg::Welcome {
        peer_id,
        nat_config: state.nat_config.clone(),
        suffix,
    });

    let (dead_tx, mut dead_rx) = watch::channel(false);
    let writer = tokio::spawn(async move {
        // Probe the client regularly: the reverse direction (server → client)
        // must carry traffic as well, otherwise an idle TLS proxy or NAT
        // reaps the connection while the client is busy hashing a file.
        let mut ping = tokio::time::interval(Duration::from_secs(15));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                msg = rx.recv() => {
                    let Some(msg) = msg else { break };
                    let Ok(text) = serde_json::to_string(&msg) else { continue };
                    if sink.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
                _ = ping.tick() => {
                    if sink.send(Message::Ping(axum::body::Bytes::new())).await.is_err() {
                        break;
                    }
                }
            }
        }
        // Tell the read loop to stop so the peer's room is released right away.
        let _ = dead_tx.send(true);
    });

    // A live client answers every Ping frame within milliseconds, so the socket
    // is silent only when the client vanished without a TCP reset (NAT mapping
    // expired, network lost, process killed). Waiting for the TCP stack to time
    // out would take minutes, during which the peer's room stayed occupied and
    // a reconnecting host got "房间码已被占用".
    const CLIENT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
    loop {
        let incoming = tokio::select! {
            _ = dead_rx.changed() => break,
            incoming = tokio::time::timeout(CLIENT_IDLE_TIMEOUT, stream.next()) => incoming,
        };
        let msg = match incoming {
            Ok(Some(Ok(msg))) => msg,
            Ok(Some(Err(_))) | Ok(None) => break,
            Err(_) => {
                debug!("client silent beyond the idle timeout, closing connection");
                break;
            }
        };
        match msg {
            Message::Text(text) => {
                let raw: &str = text.as_str();
                match serde_json::from_str::<ClientMsg>(raw) {
                    Ok(msg) => handle_client_msg(&state, &mut conn, msg).await,
                    Err(e) => send_error(&conn.tx, ec::BAD_REQUEST, format!("invalid signaling message: {e}")),
                }
            }
            Message::Close(_) => break,
            // axum answers the client's pings on its own.
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => {}
        }
    }

    leave_room(&state, &mut conn);
    drop(conn);
    drop(tx);
    writer.abort();
}

fn send_error(tx: &mpsc::UnboundedSender<ServerMsg>, code: &str, message: impl Into<String>) {
    let _ = tx.send(ServerMsg::Error {
        code: code.to_string(),
        message: message.into(),
    });
}

/// Drop a stale `conn.room` reference (for example a guest whose host closed
/// the room) so the peer can join another room.
fn ensure_membership(state: &AppState, conn: &mut Conn) {
    let Some(code) = conn.room.clone() else { return };
    let rooms = state.rooms.lock().unwrap();
    let still_member = rooms.get(&code).is_some_and(|room| {
        room.host.peer_id == conn.peer_id
            || room.guest.as_ref().is_some_and(|g| g.peer_id == conn.peer_id)
    });
    if !still_member {
        conn.room = None;
    }
}

async fn handle_client_msg(state: &AppState, conn: &mut Conn, msg: ClientMsg) {
    match msg {
        ClientMsg::Join {
            room,
            create,
            name,
            nat,
            public_addr,
        } => {
            ensure_membership(state, conn);
            if conn.room.is_some() {
                send_error(&conn.tx, ec::BAD_REQUEST, "already in a room");
                return;
            }
            let Some(code) = punch_proto::normalize_room_code(&room) else {
                send_error(&conn.tx, ec::BAD_ROOM_CODE, "房间码必须为 6 位字母数字");
                return;
            };
            let clean_name = {
                let trimmed: String = name.trim().chars().take(32).collect();
                if trimmed.is_empty() {
                    format!("节点-{:04X}", conn.peer_id & 0xFFFF)
                } else {
                    trimmed
                }
            };
            conn.name = clean_name.clone();
            let member = Member {
                peer_id: conn.peer_id,
                name: clean_name,
                nat,
                public_addr,
                tx: conn.tx.clone(),
            };

            let mut rooms = state.rooms.lock().unwrap();
            if create {
                if rooms.contains_key(&code) {
                    send_error(&conn.tx, ec::ROOM_EXISTS, "房间码已被占用，请重试");
                    return;
                }
                rooms.insert(
                    code.clone(),
                    Room {
                        host: member,
                        guest: None,
                        relay: None,
                    },
                );
                conn.room = Some(code.clone());
                let _ = conn.tx.send(ServerMsg::RoomWaiting { room: code.clone() });
                info!(room = %code, host = conn.peer_id, "room created");
            } else {
                let Some(room) = rooms.get_mut(&code) else {
                    send_error(&conn.tx, ec::ROOM_NOT_FOUND, "房间不存在或已关闭");
                    return;
                };
                if room.guest.is_some() {
                    send_error(&conn.tx, ec::ROOM_FULL, "房间已有两名节点");
                    return;
                }
                let host_info = room.host.info();
                let host_tx = room.host.tx.clone();
                let guest_info = member.info();
                let session_id = random_nonzero();
                let token = random_nonzero();
                room.guest = Some(member);
                room.relay = None;
                conn.room = Some(code.clone());

                let _ = host_tx.send(ServerMsg::RoomPaired {
                    room: code.clone(),
                    peer: guest_info,
                    session_id,
                    token,
                });
                let _ = conn.tx.send(ServerMsg::RoomPaired {
                    room: code.clone(),
                    peer: host_info,
                    session_id,
                    token,
                });
                info!(room = %code, host = room.host.peer_id, guest = conn.peer_id, "room paired");
            }
        }
        ClientMsg::Signal { to, payload } => {
            ensure_membership(state, conn);
            let Some(code) = conn.room.clone() else {
                send_error(&conn.tx, ec::NOT_IN_ROOM, "尚未加入房间");
                return;
            };
            let rooms = state.rooms.lock().unwrap();
            let Some(room) = rooms.get(&code) else {
                send_error(&conn.tx, ec::NOT_IN_ROOM, "房间已关闭");
                return;
            };
            let target = if room.host.peer_id == conn.peer_id {
                room.guest.as_ref()
            } else if room.guest.as_ref().is_some_and(|g| g.peer_id == conn.peer_id) {
                Some(&room.host)
            } else {
                None
            };
            match target {
                Some(peer) if peer.peer_id == to => {
                    let _ = peer.tx.send(ServerMsg::Signal {
                        from: conn.peer_id,
                        payload,
                    });
                }
                _ => send_error(&conn.tx, ec::PEER_NOT_FOUND, "目标节点不在房间内"),
            }
        }
        ClientMsg::AllocateRelay { to } => {
            ensure_membership(state, conn);
            let Some(code) = conn.room.clone() else {
                send_error(&conn.tx, ec::NOT_IN_ROOM, "尚未加入房间");
                return;
            };
            let mut rooms = state.rooms.lock().unwrap();
            let Some(room) = rooms.get_mut(&code) else {
                send_error(&conn.tx, ec::NOT_IN_ROOM, "房间已关闭");
                return;
            };
            let Some(guest) = room.guest.as_ref() else {
                send_error(&conn.tx, ec::NOT_PAIRED, "尚未匹配到对端节点");
                return;
            };
            if to != guest.peer_id && to != room.host.peer_id {
                send_error(&conn.tx, ec::PEER_NOT_FOUND, "目标节点不在房间内");
                return;
            }
            let peer_ids = [room.host.peer_id, guest.peer_id];
            let allocation = if let Some(existing) = room.relay {
                existing
            } else {
                let session_id = random_nonzero();
                let token = random_nonzero();
                let session = RelaySession {
                    token,
                    peers: [
                        RelayPeer {
                            peer_id: peer_ids[0],
                            endpoint: None,
                            bound: false,
                        },
                        RelayPeer {
                            peer_id: peer_ids[1],
                            endpoint: None,
                            bound: false,
                        },
                    ],
                    last_activity: Instant::now(),
                };
                state.relay.sessions.lock().unwrap().insert(session_id, session);
                let allocation = RelayAllocation {
                    session_id,
                    token,
                    peer_ids,
                };
                room.relay = Some(allocation);
                info!(room = %code, relay_session = session_id, "relay session allocated");
                allocation
            };
            let msg = ServerMsg::RelayAllocated {
                relay_addr: state.relay.advertised,
                session_id: allocation.session_id,
                token: allocation.token,
                peer_ids: allocation.peer_ids,
            };
            let _ = room.host.tx.send(msg.clone());
            let _ = guest.tx.send(msg);
        }
        ClientMsg::Leave => {
            leave_room(state, conn);
        }
        ClientMsg::Ping { ts } => {
            // Application-level heartbeat: answering keeps the connection warm
            // and lets the client detect a dead link.
            let _ = conn.tx.send(ServerMsg::Pong { ts });
        }
    }
}

fn leave_room(state: &AppState, conn: &mut Conn) {
    let Some(code) = conn.room.take() else { return };
    let mut relay_to_remove = None;
    {
        let mut rooms = state.rooms.lock().unwrap();
        let Some(room) = rooms.get(&code) else { return };
        if room.host.peer_id == conn.peer_id {
            if let Some(guest) = &room.guest {
                let _ = guest.tx.send(ServerMsg::PeerLeft {
                    peer_id: conn.peer_id,
                });
            }
            relay_to_remove = room.relay.map(|r| r.session_id);
            rooms.remove(&code);
            info!(room = %code, peer = conn.peer_id, "host left, room closed");
        } else if room.guest.as_ref().is_some_and(|g| g.peer_id == conn.peer_id) {
            relay_to_remove = room.relay.map(|r| r.session_id);
            let host_tx = room.host.tx.clone();
            let _ = host_tx.send(ServerMsg::PeerLeft {
                peer_id: conn.peer_id,
            });
            if let Some(room) = rooms.get_mut(&code) {
                room.guest = None;
                room.relay = None;
            }
            info!(room = %code, peer = conn.peer_id, "guest left");
        }
    }
    if let Some(id) = relay_to_remove {
        state.relay.sessions.lock().unwrap().remove(&id);
    }
}
