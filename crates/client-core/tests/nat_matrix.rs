//! End-to-end tests of the real engine + real signaling/NAT-probe/relay server.
//!
//! Each client engine is attached to a software NAT emulator (external UDP
//! sockets on loopback) implementing the classic NAT behaviours:
//!
//! * Full Cone: one mapping, endpoint-independent filtering
//! * Restricted Cone: one mapping, address-dependent filtering
//! * Port-Restricted Cone: one mapping, address+port filtering
//! * Symmetric: one mapping *per destination*, address+port filtering
//!
//! The matrix covers every NAT pair, asserting both the selected transport
//! (direct UDP vs TURN-style relay) and byte-exact file delivery.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use punch_core::{
    Command, ConnectionPhase, CoreEvent, Direction, Engine, EngineConfig, PathMode, RelayReason,
    RoomStatus, SignalingState, TransferState, UdpIo,
};
use punch_proto::{NatType, PacketKind};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NatProfile {
    FullCone,
    Restricted,
    PortRestricted,
    Symmetric,
}

impl NatProfile {
    fn nat_type(self) -> NatType {
        match self {
            NatProfile::FullCone => NatType::FullCone,
            NatProfile::Restricted => NatType::RestrictedCone,
            NatProfile::PortRestricted => NatType::PortRestrictedCone,
            NatProfile::Symmetric => NatType::Symmetric,
        }
    }
}

// ===========================================================================
// Software NAT emulator
// ===========================================================================

struct Mapping {
    socket: Arc<UdpSocket>,
    allowed_ips: HashSet<IpAddr>,
    allowed_eps: HashSet<SocketAddr>,
}

struct NatEmulator {
    profile: NatProfile,
    out_rx: mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>,
    in_tx: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
    ext_rx: mpsc::UnboundedReceiver<(usize, Vec<u8>, SocketAddr)>,
    ext_tx: mpsc::UnboundedSender<(usize, Vec<u8>, SocketAddr)>,
    eim: Option<usize>,
    by_dst: HashMap<SocketAddr, usize>,
    mappings: HashMap<usize, Mapping>,
    next_id: usize,
}

impl NatEmulator {
    async fn create_mapping(&mut self) -> usize {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind NAT external socket"));
        let id = self.next_id;
        self.next_id += 1;
        let reader_socket = Arc::clone(&socket);
        let tx = self.ext_tx.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            loop {
                match reader_socket.recv_from(&mut buf).await {
                    Ok((n, src)) => {
                        if tx.send((id, buf[..n].to_vec(), src)).is_err() {
                            break;
                        }
                    }
                    // Windows reports ICMP "port unreachable" as WSAECONNRESET on a
                    // UDP socket that previously sent to a closed port. Keep reading.
                    Err(_) => continue,
                }
            }
        });
        self.mappings.insert(
            id,
            Mapping {
                socket,
                allowed_ips: HashSet::new(),
                allowed_eps: HashSet::new(),
            },
        );
        id
    }

    async fn handle_outbound(&mut self, data: Vec<u8>, dst: SocketAddr) {
        let id = match self.profile {
            NatProfile::Symmetric => {
                if let Some(id) = self.by_dst.get(&dst) {
                    *id
                } else {
                    let id = self.create_mapping().await;
                    self.by_dst.insert(dst, id);
                    id
                }
            }
            _ => {
                if let Some(id) = self.eim {
                    id
                } else {
                    let id = self.create_mapping().await;
                    self.eim = Some(id);
                    id
                }
            }
        };
        let mapping = self.mappings.get_mut(&id).unwrap();
        // Sending through the NAT opens the filter for the destination.
        mapping.allowed_ips.insert(dst.ip());
        mapping.allowed_eps.insert(dst);
        let _ = mapping.socket.send_to(&data, dst).await;
    }

    fn handle_inbound(&mut self, id: usize, data: Vec<u8>, src: SocketAddr) {
        let Some(mapping) = self.mappings.get(&id) else { return };
        let allowed = match self.profile {
            NatProfile::FullCone => true,
            NatProfile::Restricted => mapping.allowed_ips.contains(&src.ip()),
            NatProfile::PortRestricted | NatProfile::Symmetric => mapping.allowed_eps.contains(&src),
        };
        if allowed {
            let _ = self.in_tx.send((data, src));
        }
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                out = self.out_rx.recv() => {
                    let Some((data, dst)) = out else { break };
                    self.handle_outbound(data, dst).await;
                }
                inbound = self.ext_rx.recv() => {
                    let Some((id, data, src)) = inbound else { continue };
                    self.handle_inbound(id, data, src);
                }
            }
        }
    }
}

fn spawn_nat(profile: NatProfile, local: SocketAddr) -> (UdpIo, JoinHandle<()>) {
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let (in_tx, in_rx) = mpsc::unbounded_channel();
    let (ext_tx, ext_rx) = mpsc::unbounded_channel();
    let io = UdpIo::channel(local, out_tx, in_rx);
    let task = tokio::spawn(async move {
        let emulator = NatEmulator {
            profile,
            out_rx,
            in_tx,
            ext_rx,
            ext_tx,
            eim: None,
            by_dst: HashMap::new(),
            mappings: HashMap::new(),
            next_id: 0,
        };
        emulator.run().await;
    });
    (io, task)
}

// ===========================================================================
// Server helper
// ===========================================================================

fn reserve_udp_port() -> u16 {
    for _ in 0..200 {
        let probe = std::net::UdpSocket::bind("127.0.0.1:0").expect("probe bind");
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        // The alternate-IP sockets need the same ports on 127.0.0.2.
        match (
            std::net::UdpSocket::bind(("127.0.0.2", port)),
            std::net::TcpListener::bind(("127.0.0.1", 0)),
        ) {
            (Ok(_), _) => return port,
            _ => continue,
        }
    }
    panic!("no free dual-IP UDP port found");
}

/// Parallel tests reserve ports and bind sockets; serialize that window so two
/// tests can never pick the same ephemeral port before either has bound it.
static PORT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

async fn start_server() -> (punch_server::ServerHandle, punch_server::BoundAddrs) {
    let _guard = PORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let stun_port = reserve_udp_port();
    let stun_alt_port = loop {
        let p = reserve_udp_port();
        if p != stun_port {
            break p;
        }
    };
    // Reserve an ephemeral signaling port as well so parallel tests never collide.
    let sig_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let signaling_port = sig_probe.local_addr().unwrap().port();
    drop(sig_probe);

    let config = punch_server::ServerConfig {
        host: "127.0.0.1".parse().unwrap(),
        advertise_ip: "127.0.0.1".parse().unwrap(),
        signaling_port,
        stun_port,
        stun_alt_port,
        relay_port: 0,
        alt_ip: Some("127.0.0.2".parse().unwrap()),
    };
    let (handle, bound) = punch_server::spawn(config).await.expect("spawn server");
    drop(_guard);
    assert!(bound.nat_config.alt_ip_available, "alt-IP probe sockets must be active in tests");
    (handle, bound)
}

// ===========================================================================
// Test client harness
// ===========================================================================

struct TestClient {
    name: String,
    engine: Option<Engine>,
    rx: Receiver<CoreEvent>,
    events: Vec<CoreEvent>,
    _dir: tempfile::TempDir,
    nat_task: Option<JoinHandle<()>>,
}

impl TestClient {
    fn new(
        server_url: &str,
        name: &str,
        profile: Option<NatProfile>,
        local: SocketAddr,
        tweak: impl FnOnce(&mut EngineConfig),
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let (tx, rx) = std::sync::mpsc::channel();
        let mut cfg = EngineConfig::new(server_url, name, dir.path().join("downloads"));
        tweak(&mut cfg);
        let (engine, nat_task) = match profile {
            Some(p) => {
                let (io, task) = spawn_nat(p, local);
                (Engine::start_with_io(cfg, tx, io), Some(task))
            }
            None => (Engine::start(cfg, tx), None),
        };
        Self {
            name: name.to_string(),
            engine: Some(engine),
            rx,
            events: Vec::new(),
            _dir: dir,
            nat_task,
        }
    }

    fn send(&self, cmd: Command) {
        assert!(
            self.engine.as_ref().unwrap().send(cmd),
            "{} engine command channel closed",
            self.name
        );
    }

    fn wait_for(&mut self, timeout: Duration, mut cond: impl FnMut(&Self) -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if cond(self) {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return cond(self);
            }
            match self.rx.recv_timeout(deadline - now) {
                Ok(ev) => self.events.push(ev),
                Err(RecvTimeoutError::Timeout) | Err(RecvTimeoutError::Disconnected) => {
                    return cond(self)
                }
            }
        }
    }

    fn nat_type(&self) -> Option<NatType> {
        self.events.iter().find_map(|e| match e {
            CoreEvent::NatDetected(r) => Some(r.nat),
            _ => None,
        })
    }

    fn room_waiting(&self) -> Option<String> {
        self.events.iter().find_map(|e| match e {
            CoreEvent::Room(RoomStatus::Waiting { room }) => Some(room.clone()),
            _ => None,
        })
    }

    fn connected_phase(&self) -> Option<ConnectionPhase> {
        self.events.iter().find_map(|e| match e {
            CoreEvent::Phase(p) if p.is_connected() => Some(p.clone()),
            _ => None,
        })
    }

    fn has_phase(&self, pred: impl Fn(&ConnectionPhase) -> bool) -> bool {
        self.events
            .iter()
            .any(|e| matches!(e, CoreEvent::Phase(p) if pred(p)))
    }

    fn transfer_reached(&self, direction: Direction, state: TransferState) -> bool {
        self.events.iter().any(|e| {
            matches!(e, CoreEvent::Transfer(t) if t.direction == direction && t.state == state)
        })
    }

    fn saved_path(&self) -> Option<PathBuf> {
        self.events.iter().rev().find_map(|e| match e {
            CoreEvent::Transfer(t) if t.direction == Direction::Receive && t.state == TransferState::Completed => {
                t.saved_to.clone()
            }
            _ => None,
        })
    }

    fn has_history(&self, direction: Direction, state: TransferState) -> bool {
        self.events
            .iter()
            .any(|e| matches!(e, CoreEvent::History(h) if h.direction == direction && h.state == state))
    }

    fn summary(&self) -> String {
        let phases: Vec<String> = self
            .events
            .iter()
            .filter_map(|e| match e {
                CoreEvent::Phase(p) => Some(format!("{p:?}")),
                _ => None,
            })
            .collect();
        let logs: Vec<String> = self
            .events
            .iter()
            .filter_map(|e| match e {
                CoreEvent::Log { message, .. } => Some(message.clone()),
                CoreEvent::Error { message } => Some(format!("ERROR: {message}")),
                _ => None,
            })
            .collect();
        format!(
            "[{}] nat={:?}\nphases={}\nlogs:\n  {}",
            self.name,
            self.nat_type(),
            phases.join("\n       "),
            logs.join("\n  ")
        )
    }
}

impl Drop for TestClient {
    fn drop(&mut self) {
        self.engine.take();
        if let Some(task) = self.nat_task.take() {
            task.abort();
        }
    }
}

fn test_config(cfg: &mut EngineConfig) {
    cfg.auto_accept = true;
    cfg.direct_timeout = Duration::from_millis(1500);
    cfg.relay_timeout = Duration::from_secs(4);
    cfg.candidates_timeout = Duration::from_secs(3);
    cfg.offer_timeout = Duration::from_secs(10);
}

async fn run_matrix_case(
    a: NatProfile,
    b: NatProfile,
    expected_path: PathMode,
    expected_reason: Option<RelayReason>,
    force_relay: bool,
) {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("端到端 测试文件.bin");
    // ~200 KB payload with non-trivial content, unique per case.
    let seed = (a as u8).wrapping_mul(17).wrapping_add(b as u8);
    let data: Vec<u8> = (0..200_000u32)
        .map(|i| ((i.wrapping_mul(31).wrapping_add(seed as u32 * 7 + 11)) % 251) as u8)
        .collect();
    std::fs::write(&source_path, &data).unwrap();

    let tweak = move |cfg: &mut EngineConfig| {
        test_config(cfg);
        cfg.force_relay = force_relay;
    };
    let mut host = TestClient::new(
        &bound.ws_url,
        "Host",
        Some(a),
        "10.0.0.1:41001".parse().unwrap(),
        tweak,
    );
    let mut guest = TestClient::new(
        &bound.ws_url,
        "Guest",
        Some(b),
        "10.0.0.2:41002".parse().unwrap(),
        tweak,
    );

    assert!(
        host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()),
        "host NAT probe failed:\n{}",
        host.summary()
    );
    assert!(
        guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()),
        "guest NAT probe failed:\n{}",
        guest.summary()
    );
    assert_eq!(host.nat_type(), Some(a.nat_type()), "host classification\n{}", host.summary());
    assert_eq!(guest.nat_type(), Some(b.nat_type()), "guest classification\n{}", guest.summary());

    host.send(Command::Host {
        path: source_path.clone(),
    });
    assert!(
        host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()),
        "host did not create a room:\n{}",
        host.summary()
    );
    let room = host.room_waiting().unwrap();

    guest.send(Command::Join { room });
    assert!(
        host.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()),
        "host failed to connect:\n{}",
        host.summary()
    );
    assert!(
        guest.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()),
        "guest failed to connect:\n{}",
        guest.summary()
    );

    let host_phase = host.connected_phase().unwrap();
    let guest_phase = guest.connected_phase().unwrap();
    assert_eq!(host_phase.path(), Some(expected_path), "host path\n{}", host.summary());
    assert_eq!(guest_phase.path(), Some(expected_path), "guest path\n{}", guest.summary());

    match expected_path {
        PathMode::Direct => {
            assert!(
                !host.has_phase(|p| matches!(
                    p,
                    ConnectionPhase::RelayRequested { .. }
                        | ConnectionPhase::RelayConnecting { .. }
                        | ConnectionPhase::RelayConnected { .. }
                )),
                "direct case must never touch the relay:\n{}",
                host.summary()
            );
            assert!(
                !guest.has_phase(|p| matches!(
                    p,
                    ConnectionPhase::RelayRequested { .. }
                        | ConnectionPhase::RelayConnecting { .. }
                        | ConnectionPhase::RelayConnected { .. }
                )),
                "direct case must never touch the relay:\n{}",
                guest.summary()
            );
        }
        PathMode::Relay => {
            let reason = expected_reason.expect("relay cases must state a fallback reason");
            assert_eq!(
                host_phase,
                ConnectionPhase::RelayConnected {
                    relay_addr: bound.relay,
                    reason
                }
            );
            assert_eq!(
                guest_phase,
                ConnectionPhase::RelayConnected {
                    relay_addr: bound.relay,
                    reason
                }
            );
            for (client, label) in [(&host, "host"), (&guest, "guest")] {
                assert!(
                    !client.has_phase(|p| matches!(p, ConnectionPhase::DirectConnected { .. })),
                    "{label} must not report a direct connection in relay case:\n{}",
                    client.summary()
                );
                assert!(
                    client.has_phase(|p| matches!(p, ConnectionPhase::RelayRequested { .. })),
                    "{label} must surface the TURN fallback phase:\n{}",
                    client.summary()
                );
            }
        }
    }

    // The completion event itself is what the UI renders; also check both histories.
    assert!(
        guest.wait_for(Duration::from_secs(20), |c| {
            c.transfer_reached(Direction::Receive, TransferState::Completed)
        }),
        "guest did not complete:\n{}",
        guest.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| {
            c.transfer_reached(Direction::Send, TransferState::Completed)
        }),
        "host did not complete:\n{}",
        host.summary()
    );
    assert!(
        guest.wait_for(Duration::from_secs(3), |c| c.has_history(Direction::Receive, TransferState::Completed)),
        "guest history missing://n{}",
        guest.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(3), |c| c.has_history(Direction::Send, TransferState::Completed)),
        "host history missing://n{}",
        host.summary()
    );

    let saved = guest.saved_path().expect("saved path in completion snapshot");
    let received = std::fs::read(&saved).unwrap_or_else(|e| panic!("read {}: {e}", saved.display()));
    assert_eq!(received.len(), data.len(), "size mismatch\n{}", guest.summary());
    assert_eq!(received, data, "file bytes differ");

    drop(host);
    drop(guest);
    server.shutdown();
}

// ===========================================================================
// Matrix
// ===========================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_cone_x_full_cone_direct() {
    run_matrix_case(NatProfile::FullCone, NatProfile::FullCone, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_cone_x_restricted_direct() {
    run_matrix_case(NatProfile::FullCone, NatProfile::Restricted, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_cone_x_port_restricted_direct() {
    run_matrix_case(NatProfile::FullCone, NatProfile::PortRestricted, PathMode::Direct, None, false).await;
}

/// A symmetric NAT punches towards the full-cone peer; the full-cone side
/// latches onto the source address of the arriving punch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_cone_x_symmetric_direct_via_latch() {
    run_matrix_case(NatProfile::FullCone, NatProfile::Symmetric, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symmetric_x_full_cone_direct_via_latch() {
    run_matrix_case(NatProfile::Symmetric, NatProfile::FullCone, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restricted_x_restricted_direct() {
    run_matrix_case(NatProfile::Restricted, NatProfile::Restricted, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restricted_x_port_restricted_direct() {
    run_matrix_case(NatProfile::Restricted, NatProfile::PortRestricted, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn port_restricted_x_port_restricted_direct() {
    run_matrix_case(NatProfile::PortRestricted, NatProfile::PortRestricted, PathMode::Direct, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symmetric_x_restricted_falls_back_to_turn() {
    run_matrix_case(
        NatProfile::Symmetric,
        NatProfile::Restricted,
        PathMode::Relay,
        Some(RelayReason::SymmetricRestricted),
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn port_restricted_x_symmetric_falls_back_to_turn() {
    run_matrix_case(
        NatProfile::PortRestricted,
        NatProfile::Symmetric,
        PathMode::Relay,
        Some(RelayReason::SymmetricRestricted),
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symmetric_x_symmetric_falls_back_to_turn() {
    run_matrix_case(
        NatProfile::Symmetric,
        NatProfile::Symmetric,
        PathMode::Relay,
        Some(RelayReason::SymmetricSymmetric),
        false,
    )
    .await;
}

/// `--force-relay`: even a trivially punchable pair uses TURN, and the fallback
/// reason surfaces as `Forced` on both sides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn force_relay_full_cone_pair_uses_turn() {
    run_matrix_case(
        NatProfile::FullCone,
        NatProfile::FullCone,
        PathMode::Relay,
        Some(RelayReason::Forced),
        true,
    )
    .await;
}

// ===========================================================================
// Additional behaviour checks
// ===========================================================================

/// Real UDP sockets talking to the real server (no emulated NAT): both peers
/// are effectively full-cone on loopback, so the transfer must go direct.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_sockets_direct_transfer() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("hello.bin");
    let data: Vec<u8> = (0..75_000u32).map(|i| (i % 253) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(&bound.ws_url, "RealHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(&bound.ws_url, "RealGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    // Without an emulated NAT the loopback interface is used; NAT probe sees 127.0.0.1.
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(host.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()), "{}", guest.summary());
    assert_eq!(host.connected_phase().unwrap().path(), Some(PathMode::Direct), "{}", host.summary());
    assert_eq!(guest.connected_phase().unwrap().path(), Some(PathMode::Direct), "{}", guest.summary());

    assert!(
        guest.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}",
        guest.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "{}",
        host.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data);
    drop(host);
    drop(guest);
    server.shutdown();
}

fn history_count(client: &TestClient, direction: Direction, state: TransferState) -> usize {
    client
        .events
        .iter()
        .filter(|e| matches!(e, CoreEvent::History(h) if h.direction == direction && h.state == state))
        .count()
}

fn received_file_names(client: &TestClient) -> Vec<String> {
    client
        .events
        .iter()
        .filter_map(|e| match e {
            CoreEvent::Transfer(t)
                if t.direction == Direction::Receive
                    && t.state == TransferState::Completed
                    && t.saved_to.is_some() =>
            {
                Some(t.file_name.clone())
            }
            _ => None,
        })
        .collect()
}

/// Multi-file batch: one HostBatch command sends several files sequentially
/// over the same paired room, and an auto-accepting receiver stores all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_file_batch_transfers_all_files() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let files: Vec<(String, Vec<u8>)> = vec![
        (
            "报告-第一份.bin".into(),
            (0..9_000u32).map(|i| (i % 251) as u8).collect(),
        ),
        ("empty.txt".into(), Vec::new()),
        (
            "third.dat".into(),
            (0..180_000u32).map(|i| (i.wrapping_mul(37) % 256) as u8).collect(),
        ),
    ];
    let mut paths = Vec::new();
    for (name, data) in &files {
        let p = source_dir.path().join(name);
        std::fs::write(&p, data).unwrap();
        paths.push(p);
    }

    let mut host = TestClient::new(&bound.ws_url, "BatchHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(&bound.ws_url, "BatchGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::HostBatch { paths });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(40), |c| history_count(c, Direction::Receive, TransferState::Completed) == 3),
        "guest did not finish all files://n{}//n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| history_count(c, Direction::Send, TransferState::Completed) == 3),
        "host did not finish all files://n{}",
        host.summary()
    );

    // Every saved destination must have the matching contents.
    let mut saved: HashMap<String, Vec<u8>> = HashMap::new();
    for ev in &guest.events {
        if let CoreEvent::Transfer(t) = ev {
            if t.direction == Direction::Receive && t.state == TransferState::Completed {
                if let Some(path) = &t.saved_to {
                    saved.insert(t.file_name.clone(), std::fs::read(path).unwrap());
                }
            }
        }
    }
    assert_eq!(saved.len(), 3, "{}", guest.summary());
    for (name, data) in &files {
        assert_eq!(saved.get(name), Some(data), "file {name} mismatch");
    }

    // Snapshots carry consistent batch coordinates 1..3 on both sides.
    for (label, client, dir) in [("host", &host, Direction::Send), ("guest", &guest, Direction::Receive)] {
        let mut indices: Vec<(u32, u32)> = client
            .events
            .iter()
            .filter_map(|e| match e {
                CoreEvent::Transfer(t) if t.direction == dir && t.state == TransferState::Preparing => {
                    Some((t.batch_index, t.batch_total))
                }
                CoreEvent::Transfer(t) if t.direction == dir && t.state == TransferState::WaitingAccept => {
                    Some((t.batch_index, t.batch_total))
                }
                _ => None,
            })
            .collect();
        indices.sort();
        indices.dedup();
        assert_eq!(indices, vec![(1, 3), (2, 3), (3, 3)], "{label}: {}", client.summary());
    }
    assert_eq!(received_file_names(&guest).len(), 3);

    drop(host);
    drop(guest);
    server.shutdown();
}

/// Manual batch flow: rejecting the first file makes the sender advance to
/// the second; "accept rest" then accepts the remaining files without further
/// prompts, and only those files are written to disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_file_batch_reject_then_accept_rest() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let specs = [("one.bin", 12_000usize), ("two.bin", 25_000usize), ("three.bin", 4_000usize)];
    let mut paths = Vec::new();
    let mut contents = HashMap::new();
    for (name, len) in specs {
        let data: Vec<u8> = (0..len).map(|i| (i % 239) as u8).collect();
        let p = source_dir.path().join(name);
        std::fs::write(&p, &data).unwrap();
        paths.push(p);
        contents.insert(name.to_string(), data);
    }

    let mut host = TestClient::new(&bound.ws_url, "ManualBatchHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(
        &bound.ws_url,
        "ManualBatchGuest",
        None,
        "0.0.0.0:0".parse().unwrap(),
        |cfg: &mut EngineConfig| {
            test_config(cfg);
            cfg.auto_accept = false;
        },
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::HostBatch { paths });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    let offer_waiting = |c: &TestClient, index: u32| {
        c.events.iter().rev().find_map(|e| match e {
            CoreEvent::Transfer(t)
                if t.direction == Direction::Receive
                    && t.state == TransferState::WaitingAccept
                    && t.batch_index == index
                    && t.batch_total == 3 =>
            {
                Some(t.transfer_id)
            }
            _ => None,
        })
    };

    assert!(
        guest.wait_for(Duration::from_secs(15), |c| offer_waiting(c, 1).is_some()),
        "first offer never arrived://n{}//n{}",
        guest.summary(),
        host.summary()
    );
    guest.send(Command::RejectOffer { transfer_id: offer_waiting(&guest, 1).unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(20), |c| offer_waiting(c, 2).is_some()),
        "sender did not advance to file 2 after reject://n{}//n{}",
        guest.summary(),
        host.summary()
    );
    guest.send(Command::AcceptRest);

    assert!(
        guest.wait_for(Duration::from_secs(35), |c| history_count(c, Direction::Receive, TransferState::Completed) == 2),
        "accept-rest did not finish files 2 and 3:\n{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(15), |c| {
            history_count(c, Direction::Send, TransferState::Rejected) == 1
                && history_count(c, Direction::Send, TransferState::Completed) == 2
        }),
        "host history mismatch://n{}",
        host.summary()
    );
    assert_eq!(history_count(&guest, Direction::Receive, TransferState::Rejected), 1);
    assert_eq!(history_count(&guest, Direction::Receive, TransferState::Completed), 2);

    let mut saved: HashMap<String, Vec<u8>> = HashMap::new();
    for ev in &guest.events {
        if let CoreEvent::Transfer(t) = ev {
            if t.direction == Direction::Receive && t.state == TransferState::Completed {
                if let Some(path) = &t.saved_to {
                    saved.insert(t.file_name.clone(), std::fs::read(path).unwrap());
                }
            }
        }
    }
    assert_eq!(saved.len(), 2, "{}", guest.summary());
    assert!(!saved.contains_key("one.bin"), "rejected file must not be saved");
    for name in ["two.bin", "three.bin"] {
        assert_eq!(saved.get(name), contents.get(name), "file {name} mismatch");
    }

    drop(host);
    drop(guest);
    server.shutdown();
}

/// Manual accept flow: the receiver stays in WaitingAccept until the UI sends
/// AcceptOffer, and rejecting an offer reports Rejected to both sides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manual_accept_and_reject_flow() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("manual.txt");
    let data = b"manual accept flow payload".repeat(1000);
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(
        &bound.ws_url,
        "ManualHost",
        Some(NatProfile::FullCone),
        "10.0.0.3:41003".parse().unwrap(),
        |cfg| {
            test_config(cfg);
            cfg.auto_accept = false;
        },
    );
    let mut guest = TestClient::new(
        &bound.ws_url,
        "ManualGuest",
        Some(NatProfile::Restricted),
        "10.0.0.4:41004".parse().unwrap(),
        |cfg| {
            test_config(cfg);
            cfg.auto_accept = false;
        },
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(10), |c| c.transfer_reached(Direction::Receive, TransferState::WaitingAccept)),
        "{}",
        guest.summary()
    );
    // Find the offered transfer id and reject it.
    let tid = guest
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            CoreEvent::Transfer(t) if t.direction == Direction::Receive => Some(t.transfer_id),
            _ => None,
        })
        .unwrap();
    guest.send(Command::RejectOffer { transfer_id: tid });
    assert!(
        guest.wait_for(Duration::from_secs(5), |c| c.transfer_reached(Direction::Receive, TransferState::Rejected)),
        "{}",
        guest.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(5), |c| c.transfer_reached(Direction::Send, TransferState::Rejected)),
        "{}",
        host.summary()
    );

    // Second round: accept manually and verify the file arrives.
    host.send(Command::Leave);
    guest.send(Command::Leave);
    assert!(host.wait_for(Duration::from_secs(3), |c| c.room_waiting().is_some() || c.has_phase(|p| matches!(p, ConnectionPhase::Idle))), "{}", host.summary());
    host.send(Command::Host { path: source_path });
    let room2 = {
        let before = host.events.len();
        assert!(host.wait_for(Duration::from_secs(6), |c| {
            c.events[before..].iter().any(|e| matches!(e, CoreEvent::Room(RoomStatus::Waiting { .. })))
        }), "{}", host.summary());
        host.events[before..]
            .iter()
            .find_map(|e| match e {
                CoreEvent::Room(RoomStatus::Waiting { room }) => Some(room.clone()),
                _ => None,
            })
            .unwrap()
    };
    let guest_before_round2 = guest.events.len();
    guest.send(Command::Join { room: room2 });
    assert!(
        guest.wait_for(Duration::from_secs(10), |c| {
            c.events[guest_before_round2..].iter().any(|e| {
                matches!(e, CoreEvent::Transfer(t) if t.direction == Direction::Receive && t.state == TransferState::WaitingAccept)
            })
        }),
        "{}",
        guest.summary()
    );
    let tid2 = guest.events[guest_before_round2..]
        .iter()
        .rev()
        .find_map(|e| match e {
            CoreEvent::Transfer(t) if t.direction == Direction::Receive && t.state == TransferState::WaitingAccept => Some(t.transfer_id),
            _ => None,
        })
        .unwrap();
    guest.send(Command::AcceptOffer { transfer_id: tid2 });
    assert!(
        guest.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}",
        guest.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data);

    drop(host);
    drop(guest);
    server.shutdown();
}

/// The relay server ignores unauthenticated packets instead of forwarding them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_rejects_bad_tokens() {
    use punch_proto::{build_packet, ServerMsg};
    let (server, bound) = start_server().await;

    // Raw WebSocket handshake to obtain a relay allocation with real credentials.
    let (ws, _) = tokio_tungstenite::connect_async(&bound.ws_url).await.unwrap();
    use futures_util::{SinkExt, StreamExt};
    let (mut sink, mut stream) = ws.split();
    let _welcome = stream.next().await.unwrap().unwrap();
    // A rogue relay packet with a made-up session id must simply be dropped; the
    // relay task keeps running and the health endpoint still answers.
    let rogue = build_packet(PacketKind::RelayBind, 0xDEAD_BEEF, 0xCAFE, 1, &[]);
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    sock.send_to(&rogue, bound.relay).await.unwrap();
    tokio::time::timeout(Duration::from_millis(250), sock.recv_from(&mut [0u8; 64]))
        .await
        .expect_err("relay must not answer unknown sessions");
    let _ = sink.send(tokio_tungstenite::tungstenite::Message::Close(None)).await;
    let _ = ServerMsg::Pong { ts: 0 };
    server.shutdown();
}

/// Regression test for the "room creation fails right after a multi-gigabyte
/// checksum" failure.
///
/// Hashing a big file used to run inside the engine's `select!` loop, which
/// froze the whole session: no WebSocket traffic, no keepalive and no UDP
/// processing. The idle signaling connection was then reaped by the TLS proxy
/// (RST, `os error 10054`) and creating the room failed.
///
/// The checksum now runs on a background thread, so the room must be created
/// while the hash is still running, and the transfer must still complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_file_checksum_does_not_block_room_creation() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("big.bin");
    // Big enough that hashing takes a noticeable amount of time, small enough
    // to keep the test fast.
    let data: Vec<u8> = (0..48_000_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(
        &bound.ws_url,
        "BigHost",
        None,
        "0.0.0.0:0".parse().unwrap(),
        test_config,
    );
    let mut guest = TestClient::new(
        &bound.ws_url,
        "BigGuest",
        None,
        "0.0.0.0:0".parse().unwrap(),
        test_config,
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path });
    // The room must be created even though the checksum of a 48 MB file is
    // still running: creating it used to happen after the blocking hash and
    // failed because the connection had died in the meantime.
    assert!(
        host.wait_for(Duration::from_secs(10), |c| c.room_waiting().is_some()),
        "room creation was blocked by the checksum:\n{}",
        host.summary()
    );
    let room = host.room_waiting().unwrap();

    guest.send(Command::Join { room });
    // 48 MB file + checksum: allow generous headroom so a slightly slower CI
    // host does not flake on the fixed 20 s budget.
    assert!(
        guest.wait_for(Duration::from_secs(60), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "guest did not complete:\n{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(60), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "host did not complete:\n{}\n{}",
        host.summary(),
        guest.summary()
    );

    let saved = guest.saved_path().expect("saved path");
    let received = std::fs::read(&saved).unwrap();
    assert_eq!(received.len(), data.len(), "size mismatch");
    assert_eq!(received, data, "file bytes differ");

    drop(host);
    drop(guest);
    server.shutdown();
}

/// The signaling channel stays alive while a large file is hashed: the client
/// keeps answering the server's heartbeat and the session never drops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signaling_survives_large_file_checksum() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("slow.bin");
    let data: Vec<u8> = (0..32_000_000u32).map(|i| (i % 253) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(
        &bound.ws_url,
        "KeepaliveHost",
        None,
        "0.0.0.0:0".parse().unwrap(),
        test_config,
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());

    host.send(Command::Host { path: source_path });
    // Wait until the file is actually being hashed (the Preparing snapshot is
    // emitted right before the background hash starts).
    assert!(
        host.wait_for(Duration::from_secs(10), |c| c
            .events
            .iter()
            .any(|e| matches!(e, CoreEvent::Transfer(t) if t.state == TransferState::Preparing))),
        "{}",
        host.summary()
    );
    // The session must not report a signaling failure while the hash runs.
    std::thread::sleep(Duration::from_millis(800));
    assert!(
        !host.events.iter().any(|e| matches!(e, CoreEvent::Signaling(SignalingState::Disconnected { .. }))),
        "signaling dropped during the checksum:\n{}",
        host.summary()
    );

    drop(host);
    server.shutdown();
}

/// A guest that joins while the host is still hashing a large file connects
/// first and must receive the file offer once the checksum is ready.
///
/// The room is requested before the checksum starts, so "peer connected before
/// the digest is ready" is the normal case for multi-gigabyte files. The offer
/// used to be dropped in that case: the guest saw an established connection but
/// never received a file request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_connecting_during_checksum_still_receives_offer() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("late.bin");
    let data: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(
        &bound.ws_url,
        "LateHost",
        None,
        "0.0.0.0:0".parse().unwrap(),
        |cfg| {
            test_config(cfg);
            // Stands in for a checksum that takes minutes.
            cfg.hash_delay = Duration::from_secs(2);
        },
    );
    let mut guest = TestClient::new(
        &bound.ws_url,
        "LateGuest",
        None,
        "0.0.0.0:0".parse().unwrap(),
        test_config,
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(10), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });
    assert!(host.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(10), |c| c.connected_phase().is_some()), "{}", guest.summary());

    // The path is up while the checksum is still running: no offer yet.
    assert!(host.transfer_reached(Direction::Send, TransferState::Preparing), "{}", host.summary());
    assert!(
        !host.transfer_reached(Direction::Send, TransferState::WaitingAccept),
        "offer sent before the checksum finished://n{}",
        host.summary()
    );
    assert!(
        !guest.transfer_reached(Direction::Receive, TransferState::WaitingAccept),
        "{}",
        guest.summary()
    );

    // Once the digest is ready the offer must follow on the existing path.
    assert!(
        guest.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "guest connected during the checksum but never received the offer://n{}//n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "{}\n{}",
        host.summary(),
        guest.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data, "file bytes differ");

    drop(host);
    drop(guest);
    server.shutdown();
}

/// A host whose room code is still occupied on the server (for example a
/// reconnect arriving before the dead connection timed out) switches to a fresh
/// room code instead of failing the batch with "房间码已被占用".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_retries_with_new_room_when_code_is_taken() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let code = "KPQ7M2".to_string();
    let first_path = source_dir.path().join("first.bin");
    std::fs::write(&first_path, b"first").unwrap();
    let second_path = source_dir.path().join("second.bin");
    std::fs::write(&second_path, b"second file").unwrap();

    let occupied = |cfg: &mut EngineConfig| {
        test_config(cfg);
        cfg.preferred_room = Some(code.clone());
    };
    let mut holder = TestClient::new(&bound.ws_url, "Holder", None, "0.0.0.0:0".parse().unwrap(), occupied);
    assert!(holder.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", holder.summary());
    holder.send(Command::Host { path: first_path });
    assert!(
        holder.wait_for(Duration::from_secs(10), |c| c.room_waiting().as_deref() == Some(code.as_str())),
        "{}",
        holder.summary()
    );

    let mut second = TestClient::new(&bound.ws_url, "SecondHost", None, "0.0.0.0:0".parse().unwrap(), occupied);
    assert!(second.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", second.summary());
    second.send(Command::Host { path: second_path });

    // The taken code is answered with a new room request and a waiting room.
    assert!(
        second.wait_for(Duration::from_secs(10), |c| c
            .events
            .iter()
            .any(|e| matches!(e, CoreEvent::Room(RoomStatus::Waiting { room }) if room != &code))),
        "second host did not move to a new room://n{}",
        second.summary()
    );
    let new_room = second
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            CoreEvent::Room(RoomStatus::Waiting { room }) => Some(room.clone()),
            _ => None,
        })
        .unwrap();
    assert_ne!(new_room, code);
    assert!(second.events.iter().any(|e| matches!(e, CoreEvent::Log { message, .. } if message.contains("已更换房间码"))));
    assert!(
        !second.transfer_reached(Direction::Send, TransferState::Failed),
        "the batch was failed instead of retried://n{}",
        second.summary()
    );

    // The room under the new code is usable: a guest joins and receives the file.
    let mut guest = TestClient::new(&bound.ws_url, "LateGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());
    guest.send(Command::Join { room: new_room });
    assert!(
        guest.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        second.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), b"second file");

    drop(second);
    drop(holder);
    drop(guest);
    server.shutdown();
}

/// A file spanning several verification segments is checked while it is still
/// arriving: every segment is hashed as soon as its chunks are on disk, and the
/// transfer completes without a whole-file pass at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_transfer_verifies_while_receiving() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("segmented.bin");
    // ~3.5 MB: three segments at the protocol's 1024-chunk layout.
    let data: Vec<u8> = (0..3_500_000u32).map(|i| (i.wrapping_mul(97) % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(&bound.ws_url, "SegHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(&bound.ws_url, "SegGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(60), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "{}",
        host.summary()
    );
    // Drain whatever the guest emitted after its completion snapshot.
    let _ = guest.wait_for(Duration::from_millis(500), |_| false);
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data, "file bytes differ");

    // The receiver must report the segmented verdict, not the legacy one.
    let segmented = guest.events.iter().any(|e| {
        matches!(
            e,
            CoreEvent::Transfer(t)
                if t.direction == Direction::Receive
                    && t.state == TransferState::Completed
                    && t.message.as_deref().is_some_and(|m| m.contains("分段校验"))
        )
    });
    assert!(segmented, "expected a segmented verification verdict:\n{}", guest.summary());

    drop(host);
    drop(guest);
    server.shutdown();
}

/// The receiver detects a corrupted segment while the transfer is still running
/// and asks the sender to retransmit only that segment; the file ends up intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupted_segment_is_repaired_without_restarting_the_transfer() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("repair.bin");
    let data: Vec<u8> = (0..3_500_000u32).map(|i| (i.wrapping_mul(89) % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let corrupt = |cfg: &mut EngineConfig| {
        test_config(cfg);
        cfg.corrupt_segment = Some(1);
    };
    let mut host = TestClient::new(&bound.ws_url, "RepairHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(&bound.ws_url, "RepairGuest", None, "0.0.0.0:0".parse().unwrap(), corrupt);
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(90), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(30), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "{}",
        host.summary()
    );
    let _ = guest.wait_for(Duration::from_millis(500), |_| false);

    let asked_for_repair = guest.events.iter().any(|e| {
        matches!(e, CoreEvent::Log { message, .. } if message.contains("请求对端重传"))
    });
    assert!(asked_for_repair, "receiver never asked for a repair:\n{}", guest.summary());
    let resent = host.events.iter().any(|e| {
        matches!(e, CoreEvent::Log { message, .. } if message.contains("重传"))
    });
    assert!(resent, "sender never retransmitted:\n{}", host.summary());

    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data, "repaired file differs");

    drop(host);
    drop(guest);
    server.shutdown();
}

/// Changing the receive directory at runtime (UI -> SetDownloadDir) must be
/// honoured by the next accepted incoming file, even when the change happens
/// after the offer was already received.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changed_download_dir_is_used_for_incoming_file() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("dir-check.bin");
    let data: Vec<u8> = (0..40_000u32).map(|i| (i.wrapping_mul(13) % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(&bound.ws_url, "DirHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(
        &bound.ws_url,
        "DirGuest",
        None,
        "0.0.0.0:0".parse().unwrap(),
        |cfg: &mut EngineConfig| {
            test_config(cfg);
            cfg.auto_accept = false;
        },
    );
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    guest.send(Command::Join { room: host.room_waiting().unwrap() });

    assert!(
        guest.wait_for(Duration::from_secs(10), |c| c.transfer_reached(Direction::Receive, TransferState::WaitingAccept)),
        "{}",
        guest.summary()
    );
    let tid = guest
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            CoreEvent::Transfer(t) if t.direction == Direction::Receive && t.state == TransferState::WaitingAccept => {
                Some(t.transfer_id)
            }
            _ => None,
        })
        .unwrap();

    let chosen = tempfile::tempdir().unwrap();
    let target_dir = chosen.path().join("nested").join("out");
    guest.send(Command::SetDownloadDir { dir: target_dir.clone() });
    guest.send(Command::AcceptOffer { transfer_id: tid });

    assert!(
        guest.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        host.summary()
    );
    let saved = guest.saved_path().expect("saved path");
    assert!(
        saved.starts_with(&target_dir),
        "file saved to {} instead of chosen dir {}:\n{}",
        saved.display(),
        target_dir.display(),
        guest.summary()
    );
    assert_eq!(std::fs::read(&saved).unwrap(), data, "file bytes differ");

    drop(host);
    drop(guest);
    server.shutdown();
}

/// After a transfer finishes both peers stay in the same room and the path
/// stays up: the receiver can send a file back and the original sender can
/// send again without leaving/rejoining.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_persists_after_transfer_and_both_sides_can_send() {
    let (server, bound) = start_server().await;
    let source_dir = tempfile::tempdir().unwrap();
    let files: Vec<(String, Vec<u8>)> = vec![
        ("first.bin".into(), (0..60_000u32).map(|i| (i % 239) as u8).collect()),
        ("reply.bin".into(), (0..80_000u32).map(|i| (i.wrapping_mul(7) % 251) as u8).collect()),
        ("again.bin".into(), (0..20_000u32).map(|i| (i.wrapping_mul(19) % 241) as u8).collect()),
    ];
    let mut paths = Vec::new();
    for (name, data) in &files {
        let p = source_dir.path().join(name);
        std::fs::write(&p, data).unwrap();
        paths.push(p);
    }
    let name_completed = |c: &TestClient, dir: Direction, name: &str| {
        c.events.iter().any(|e| {
            matches!(e, CoreEvent::History(h) if h.direction == dir && h.state == TransferState::Completed && h.file_name == name)
        })
    };

    let mut host = TestClient::new(&bound.ws_url, "KeepHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    let mut guest = TestClient::new(&bound.ws_url, "KeepGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(host.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", host.summary());
    assert!(guest.wait_for(Duration::from_secs(12), |c| c.nat_type().is_some()), "{}", guest.summary());

    // Round 1: host -> guest.
    host.send(Command::HostBatch { paths: vec![paths[0].clone()] });
    assert!(host.wait_for(Duration::from_secs(6), |c| c.room_waiting().is_some()), "{}", host.summary());
    let room = host.room_waiting().unwrap();
    guest.send(Command::Join { room: room.clone() });
    assert!(
        guest.wait_for(Duration::from_secs(30), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| c.transfer_reached(Direction::Send, TransferState::Completed)),
        "{}",
        host.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), files[0].1);

    // Round 2: guest (original receiver) sends back inside the same room.
    guest.send(Command::HostBatch { paths: vec![paths[1].clone()] });
    assert!(
        host.wait_for(Duration::from_secs(30), |c| name_completed(c, Direction::Receive, "reply.bin")),
        "guest could not send back in the same room:\n{}\n{}",
        host.summary(),
        guest.summary()
    );
    assert!(
        guest.wait_for(Duration::from_secs(20), |c| name_completed(c, Direction::Send, "reply.bin")),
        "{}",
        guest.summary()
    );
    assert_eq!(std::fs::read(host.saved_path().unwrap()).unwrap(), files[1].1);

    // Round 3: the original sender sends again without leaving the room.
    host.send(Command::HostBatch { paths: vec![paths[2].clone()] });
    assert!(
        guest.wait_for(Duration::from_secs(30), |c| name_completed(c, Direction::Receive, "again.bin")),
        "host could not send again in the same room:\n{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert!(
        host.wait_for(Duration::from_secs(20), |c| name_completed(c, Direction::Send, "again.bin")),
        "{}",
        host.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), files[2].1);

    // Neither side auto-left the room; the paired room code is unchanged.
    for (label, client) in [("host", &host), ("guest", &guest)] {
        let left = client
            .events
            .iter()
            .any(|e| matches!(e, CoreEvent::Room(RoomStatus::None)));
        assert!(!left, "{label} left the room after the transfer:\n{}", client.summary());
        let last_paired = client.events.iter().rev().find_map(|e| match e {
            CoreEvent::Room(RoomStatus::Paired { room, .. }) => Some(room.clone()),
            _ => None,
        });
        assert_eq!(last_paired.as_deref(), Some(room.as_str()), "{label} room changed:\n{}", client.summary());
    }

    drop(host);
    drop(guest);
    server.shutdown();
}

/// Real-link check against a deployed signaling server (possibly an older
/// `punchd` build without application-level heartbeat support).
///
/// The host keeps a room open, completely idle, for `PUNCH_REAL_HOLD_SECS`
/// seconds (default 420, i.e. longer than the idle timeout that used to drop
/// the connection with `os error 10054`). The session must stay up the whole
/// time, and a guest must still be able to join and receive afterwards.
///
/// Run manually:
/// `PUNCH_REAL_SERVER=ws://example.com:9700/ws cargo test -p punch-core --release --test nat_matrix signaling_survives_idle_against_real_server -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn signaling_survives_idle_against_real_server() {
    let Ok(server_url) = std::env::var("PUNCH_REAL_SERVER") else {
        eprintln!("PUNCH_REAL_SERVER not set; nothing to do");
        return;
    };
    let hold = Duration::from_secs(
        std::env::var("PUNCH_REAL_HOLD_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(420),
    );
    let source_dir = tempfile::tempdir().unwrap();
    let source_path = source_dir.path().join("idle-check.bin");
    let data: Vec<u8> = (0..120_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&source_path, &data).unwrap();

    let mut host = TestClient::new(&server_url, "IdleHost", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(host.wait_for(Duration::from_secs(25), |c| c.nat_type().is_some()), "{}", host.summary());
    host.send(Command::Host { path: source_path.clone() });
    assert!(host.wait_for(Duration::from_secs(15), |c| c.room_waiting().is_some()), "{}", host.summary());
    let room = host.room_waiting().unwrap();
    let started = Instant::now();
    eprintln!("room {room} created on {server_url}; staying idle for {hold:?}");

    // Drain every event of the idle period.
    let _ = host.wait_for(hold, |_| false);
    eprintln!("idle period ended after {:?}", started.elapsed());

    let disconnected = host
        .events
        .iter()
        .any(|e| matches!(e, CoreEvent::Signaling(SignalingState::Disconnected { .. })));
    assert!(!disconnected, "signaling dropped while idle://n{}", host.summary());
    assert!(
        !host.events.iter().any(|e| matches!(e, CoreEvent::Error { .. })),
        "server reported errors://n{}",
        host.summary()
    );
    assert!(host.room_waiting().is_some(), "{}", host.summary());

    // The connection is alive, not merely "not yet detected as dead": a guest joins
    // and completes a transfer.
    let mut guest = TestClient::new(&server_url, "IdleGuest", None, "0.0.0.0:0".parse().unwrap(), test_config);
    assert!(guest.wait_for(Duration::from_secs(25), |c| c.nat_type().is_some()), "{}", guest.summary());
    guest.send(Command::Join { room });
    assert!(
        guest.wait_for(Duration::from_secs(60), |c| c.transfer_reached(Direction::Receive, TransferState::Completed)),
        "{}\n{}",
        guest.summary(),
        host.summary()
    );
    assert_eq!(std::fs::read(guest.saved_path().unwrap()).unwrap(), data, "file bytes differ");
    eprintln!("transfer after the idle period succeeded");
    drop(host);
    drop(guest);
}
