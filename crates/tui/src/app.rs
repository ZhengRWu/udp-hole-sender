//! TUI application state: projects engine events and maps key presses to
//! engine commands. Rendering lives in `ui.rs`.

use std::path::PathBuf;
use std::sync::mpsc::{Receiver, TryRecvError};
use std::time::{Duration, Instant};

use chrono::Local;
use punch_core::config::{self, PersistedConfig};
use punch_core::util::format_bytes;
use punch_core::{
    Command, ConnectionPhase, CoreEvent, Direction, Engine, EngineConfig, LogLevel, PathMode,
    RelayReason, RoomRole, RoomStatus, SignalingState, TransferRecord, TransferSnapshot,
    TransferState,
};
use punch_proto::{NatReport, NatType, PeerInfo, normalize_room_code};
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::input::{InputKind, TextInput};

/// Launch options derived from CLI arguments and persisted config.
#[derive(Clone, Debug)]
pub struct LaunchOptions {
    pub server_url: String,
    pub name: String,
    pub download_dir: PathBuf,
    pub auto_host: Vec<PathBuf>,
    pub auto_join: Option<String>,
    pub force_relay: bool,
    pub preferred_room: Option<String>,
    pub auto_accept: bool,
}

pub struct LogEntry {
    pub time: String,
    pub level: LogLevel,
    pub message: String,
}

pub struct HistoryItem {
    pub time: String,
    pub record: TransferRecord,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModalKind {
    Host,
    Join,
    Server,
    DownloadDir,
}

pub struct Modal {
    pub kind: ModalKind,
    pub input: TextInput,
    pub error: Option<String>,
}

pub struct TuiApp {
    engine: Option<Engine>,
    rx: Receiver<CoreEvent>,

    pub server_url: String,
    pub name: String,
    pub download_dir: PathBuf,
    force_relay: bool,
    auto_accept: bool,
    preferred_room: Option<String>,
    auto_host: Vec<PathBuf>,
    auto_join: Option<String>,
    auto_actions_done: bool,

    pub signaling: SignalingState,
    pub nat_report: Option<NatReport>,
    pub peer_id: Option<u64>,
    pub room: RoomStatus,
    pub phase: ConnectionPhase,
    pub relay_reason: Option<RelayReason>,
    pub turn_ever_used: bool,

    pub transfer: Option<TransferSnapshot>,
    pub history: Vec<HistoryItem>,
    pub logs: Vec<LogEntry>,
    /// Lines scrolled up from the bottom of the log panel (0 = follow tail).
    pub log_scroll: usize,
    pub error_banner: Option<String>,
    pub toast: Option<(String, Instant)>,
    pub modal: Option<Modal>,
    pub should_quit: bool,
}

impl TuiApp {
    pub fn new(opts: LaunchOptions) -> Self {
        let mut app = Self {
            engine: None,
            rx: std::sync::mpsc::channel().1,
            server_url: opts.server_url,
            name: opts.name,
            download_dir: opts.download_dir,
            force_relay: opts.force_relay,
            auto_accept: opts.auto_accept,
            preferred_room: opts.preferred_room,
            auto_host: opts.auto_host,
            auto_join: opts.auto_join,
            auto_actions_done: false,
            signaling: SignalingState::Connecting,
            nat_report: None,
            peer_id: None,
            room: RoomStatus::None,
            phase: ConnectionPhase::Idle,
            relay_reason: None,
            turn_ever_used: false,
            transfer: None,
            history: Vec::new(),
            logs: Vec::new(),
            log_scroll: 0,
            error_banner: None,
            toast: None,
            modal: None,
            should_quit: false,
        };
        app.push_log(LogLevel::Info, format!("启动客户端：{}", app.name));
        app.spawn_engine();
        app
    }

    fn spawn_engine(&mut self) {
        let mut cfg = EngineConfig::new(
            self.server_url.clone(),
            self.name.clone(),
            self.download_dir.clone(),
        );
        cfg.force_relay = self.force_relay;
        cfg.auto_accept = self.auto_accept;
        cfg.preferred_room = self.preferred_room.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        self.engine = Some(Engine::start(cfg, tx));
        self.rx = rx;
    }

    fn send(&self, cmd: Command) {
        if let Some(engine) = &self.engine {
            engine.send(cmd);
        }
    }

    fn push_log(&mut self, level: LogLevel, message: impl Into<String>) {
        let time = Local::now().format("%H:%M:%S").to_string();
        self.logs.push(LogEntry {
            time,
            level,
            message: message.into(),
        });
        if self.logs.len() > 200 {
            let drop = self.logs.len() - 200;
            self.logs.drain(0..drop);
        }
    }

    fn set_toast(&mut self, text: impl Into<String>) {
        self.toast = Some((text.into(), Instant::now()));
    }

    // -----------------------------------------------------------------------
    // Engine event projection
    // -----------------------------------------------------------------------

    pub fn drain_events(&mut self) {
        loop {
            match self.rx.try_recv() {
                Ok(ev) => self.apply_event(ev),
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }
        if let Some((_, at)) = &self.toast {
            if at.elapsed() > Duration::from_millis(2200) {
                self.toast = None;
            }
        }
    }

    fn apply_event(&mut self, event: CoreEvent) {
        match event {
            CoreEvent::Signaling(state) => {
                if let SignalingState::Connected { peer_id, .. } = &state {
                    self.peer_id = Some(*peer_id);
                    if !self.auto_actions_done {
                        self.auto_actions_done = true;
                        if !self.auto_host.is_empty() {
                            let paths = std::mem::take(&mut self.auto_host);
                            self.send(Command::HostBatch { paths });
                        } else if let Some(room) = self.auto_join.take() {
                            if let Some(code) = normalize_room_code(&room) {
                                self.send(Command::Join { room: code });
                            } else {
                                self.push_log(LogLevel::Error, format!("自动加入的房间码无效：{room}"));
                            }
                        }
                    }
                }
                if matches!(state, SignalingState::Connecting) {
                    self.error_banner = None;
                }
                self.signaling = state;
            }
            CoreEvent::NatDetected(report) => {
                self.nat_report = Some(report);
            }
            CoreEvent::Room(status) => {
                match &status {
                    RoomStatus::None => {
                        if matches!(self.phase, ConnectionPhase::Idle) {
                            self.turn_ever_used = false;
                            self.relay_reason = None;
                        }
                    }
                    RoomStatus::Paired { .. } => {
                        self.turn_ever_used = false;
                        self.relay_reason = None;
                    }
                    _ => {}
                }
                self.room = status;
            }
            CoreEvent::Phase(phase) => {
                match &phase {
                    ConnectionPhase::RelayRequested { reason }
                    | ConnectionPhase::RelayConnecting { reason, .. }
                    | ConnectionPhase::RelayConnected { reason, .. } => {
                        self.relay_reason = Some(*reason);
                        self.turn_ever_used = true;
                    }
                    ConnectionPhase::Idle
                    | ConnectionPhase::WaitingForPeer { .. }
                    | ConnectionPhase::ExchangingCandidates
                    | ConnectionPhase::Punching
                    | ConnectionPhase::DirectConnected { .. } => {
                        self.turn_ever_used = false;
                        self.relay_reason = None;
                    }
                }
                self.phase = phase;
            }
            CoreEvent::Transfer(snapshot) => {
                self.transfer = Some(snapshot);
            }
            CoreEvent::History(record) => {
                let time = Local::now().format("%H:%M").to_string();
                self.history.insert(0, HistoryItem { time, record });
                self.history.truncate(30);
            }
            CoreEvent::Log { level, message } => {
                self.push_log(level, message);
                // Keep following the tail when the user has not scrolled up.
                if self.log_scroll > 0 {
                    // A new line arrived above the viewport; keep the visible
                    // window anchored by not changing the offset from the end
                    // (offset is counted from the bottom, so it stays stable).
                }
            }
            CoreEvent::Error { message } => {
                self.error_banner = Some(message);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Derived state
    // -----------------------------------------------------------------------

    pub fn signaling_connected(&self) -> bool {
        matches!(self.signaling, SignalingState::Connected { .. })
    }

    pub fn room_code(&self) -> Option<String> {
        match &self.room {
            RoomStatus::Joining { room, .. }
            | RoomStatus::Waiting { room }
            | RoomStatus::Paired { room, .. } => Some(room.clone()),
            RoomStatus::None => None,
        }
    }

    pub fn peer(&self) -> Option<&PeerInfo> {
        match &self.room {
            RoomStatus::Paired { peer, .. } => Some(peer),
            _ => None,
        }
    }

    pub fn peer_name(&self) -> String {
        self.peer()
            .map(|p| p.name.clone())
            .unwrap_or_else(|| "对端".into())
    }

    pub fn path_mode(&self) -> Option<PathMode> {
        self.phase.path()
    }

    pub fn is_relay_active(&self) -> bool {
        matches!(
            self.phase,
            ConnectionPhase::RelayRequested { .. }
                | ConnectionPhase::RelayConnecting { .. }
                | ConnectionPhase::RelayConnected { .. }
        )
    }

    pub fn turn_banner_active(&self) -> bool {
        self.turn_ever_used && self.is_relay_active()
    }

    pub fn can_host(&self) -> bool {
        if !self.signaling_connected() {
            return false;
        }
        match &self.room {
            RoomStatus::None => true,
            RoomStatus::Paired { .. } => {
                self.transfer.as_ref().is_none_or(|t| !t.state.is_active())
            }
            _ => false,
        }
    }

    pub fn can_join(&self) -> bool {
        self.signaling_connected() && matches!(self.room, RoomStatus::None)
    }

    /// Pending incoming offer that waits for an explicit decision.
    pub fn pending_offer_id(&self) -> Option<u64> {
        self.transfer.as_ref().and_then(|t| {
            (t.direction == Direction::Receive && t.state == TransferState::WaitingAccept)
                .then_some(t.transfer_id)
        })
    }

    /// Whether a transfer can currently be aborted with `c`.
    pub fn can_cancel(&self) -> bool {
        self.transfer
            .as_ref()
            .is_some_and(|t| t.state.is_active() && t.state != TransferState::WaitingAccept)
    }

    pub fn phase_short(&self) -> (&'static str, u32) {
        match &self.phase {
            ConnectionPhase::Idle => ("空闲", crate::ui::TEXT_3),
            ConnectionPhase::WaitingForPeer { .. } => ("等待对端加入房间", crate::ui::ACCENT),
            ConnectionPhase::ExchangingCandidates => ("交换候选地址", crate::ui::BLUE),
            ConnectionPhase::Punching => ("UDP 打洞中", crate::ui::BLUE),
            ConnectionPhase::DirectConnected { .. } => ("P2P 直连已建立", crate::ui::GREEN),
            ConnectionPhase::RelayRequested { .. } => ("正在申请 TURN 中继", crate::ui::AMBER),
            ConnectionPhase::RelayConnecting { .. } => ("正在绑定 TURN 中继", crate::ui::AMBER),
            ConnectionPhase::RelayConnected { .. } => ("TURN 中继已连通", crate::ui::AMBER),
        }
    }

    // -----------------------------------------------------------------------
    // Key handling
    // -----------------------------------------------------------------------

    pub fn handle_key(&mut self, key: KeyEvent) {
        if self.modal.is_some() {
            self.handle_modal_key(key);
            return;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Char('c') if ctrl => self.should_quit = true,
            KeyCode::Char('q') => self.should_quit = true,
            KeyCode::Char('h') => self.open_modal(ModalKind::Host),
            KeyCode::Char('j') => self.open_modal(ModalKind::Join),
            KeyCode::Char('e') => self.open_modal(ModalKind::Server),
            KeyCode::Char('d') => self.open_modal(ModalKind::DownloadDir),
            KeyCode::Char('a') => self.accept_offer(),
            KeyCode::Char('A') => self.accept_rest(),
            KeyCode::Char('r') => self.reject_offer(),
            KeyCode::Char('c') if !ctrl => self.cancel_transfer(),
            KeyCode::Char('l') => self.leave_room(),
            KeyCode::Char('R') => self.reconnect(),
            KeyCode::Up => self.scroll_logs(1),
            KeyCode::Down => self.scroll_logs(-1),
            KeyCode::PageUp => self.scroll_logs(8),
            KeyCode::PageDown => self.scroll_logs(-8),
            KeyCode::Home => self.log_scroll = usize::MAX / 2,
            KeyCode::End => self.log_scroll = 0,
            _ => {}
        }
    }

    pub fn handle_paste(&mut self, text: &str) {
        if let Some(modal) = self.modal.as_mut() {
            modal.input.insert_str(text);
            modal.error = None;
        }
    }

    fn handle_modal_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if let KeyCode::Char('c') = key.code {
            if ctrl {
                self.should_quit = true;
                return;
            }
        }
        let Some(modal) = self.modal.as_mut() else {
            return;
        };
        match key.code {
            KeyCode::Esc => {
                self.modal = None;
            }
            KeyCode::Enter => self.submit_modal(),
            KeyCode::Backspace => {
                modal.input.backspace();
                modal.error = None;
            }
            KeyCode::Delete => {
                modal.input.delete();
                modal.error = None;
            }
            KeyCode::Left => modal.input.move_left(),
            KeyCode::Right => modal.input.move_right(),
            KeyCode::Home => modal.input.move_home(),
            KeyCode::End => modal.input.move_end(),
            KeyCode::Char('u') if ctrl => {
                modal.input.clear();
                modal.error = None;
            }
            KeyCode::Char(c) if !ctrl => {
                modal.input.insert_char(c);
                modal.error = None;
            }
            _ => {}
        }
    }

    fn open_modal(&mut self, kind: ModalKind) {
        let modal = match kind {
            ModalKind::Host => {
                if !self.can_host() {
                    let msg = if !self.signaling_connected() {
                        "信令服务器未连接，无法创建房间"
                    } else {
                        "当前正在等待对端加入或传输进行中，暂时无法创建新房间"
                    };
                    self.set_toast(msg);
                    return;
                }
                Modal {
                    kind,
                    input: TextInput::new(InputKind::Text, ""),
                    error: None,
                }
            }
            ModalKind::Join => {
                if !self.can_join() {
                    let msg = if !self.signaling_connected() {
                        "信令服务器未连接，无法加入房间"
                    } else {
                        "当前已在房间中，请先离开房间（l）再加入新房间"
                    };
                    self.set_toast(msg);
                    return;
                }
                Modal {
                    kind,
                    input: TextInput::new(InputKind::Room, ""),
                    error: None,
                }
            }
            ModalKind::Server => Modal {
                kind,
                input: TextInput::new(InputKind::Text, &self.server_url),
                error: None,
            },
            ModalKind::DownloadDir => Modal {
                kind,
                input: TextInput::new(InputKind::Text, &self.download_dir.to_string_lossy()),
                error: None,
            },
        };
        self.modal = Some(modal);
    }

    fn submit_modal(&mut self) {
        let Some(modal) = self.modal.take() else {
            return;
        };
        match modal.kind {
            ModalKind::Host => {
                let paths = parse_paths(modal.input.value());
                if paths.is_empty() {
                    self.modal = Some(Modal {
                        error: Some("请输入至少一个文件路径".into()),
                        ..modal
                    });
                    return;
                }
                let missing: Vec<String> = paths
                    .iter()
                    .filter(|p| !p.is_file())
                    .map(|p| p.display().to_string())
                    .collect();
                if !missing.is_empty() {
                    self.modal = Some(Modal {
                        error: Some(format!("文件不存在或不是普通文件：{}", missing.join("、"))),
                        ..modal
                    });
                    return;
                }
                let count = paths.len();
                self.error_banner = None;
                self.send(Command::HostBatch { paths });
                self.push_log(LogLevel::Info, format!("已提交发送任务（{count} 个文件），等待计算校验和"));
                self.set_toast("已开始准备发送");
            }
            ModalKind::Join => {
                let Some(code) = normalize_room_code(modal.input.value()) else {
                    self.modal = Some(Modal {
                        error: Some("请输入 6 位有效房间码（字母与数字）".into()),
                        ..modal
                    });
                    return;
                };
                self.error_banner = None;
                self.send(Command::Join { room: code.clone() });
                self.push_log(LogLevel::Info, format!("正在加入房间 {code}"));
                self.set_toast(format!("正在加入房间 {code}"));
            }
            ModalKind::Server => {
                let url = match config::normalize_server_url(modal.input.value()) {
                    Ok(url) => url,
                    Err(e) => {
                        self.modal = Some(Modal {
                            error: Some(e),
                            ..modal
                        });
                        return;
                    }
                };
                let saved = PersistedConfig {
                    server_url: url.clone(),
                    download_dir: Some(self.download_dir.clone()),
                };
                if let Err(e) = config::save(&saved) {
                    self.modal = Some(Modal {
                        error: Some(format!("保存配置失败：{e}")),
                        ..modal
                    });
                    return;
                }
                if url == self.server_url {
                    self.push_log(LogLevel::Info, format!("信令服务器配置已保存：{url}"));
                    self.set_toast("服务器配置已保存");
                    return;
                }
                self.restart_engine(url);
            }
            ModalKind::DownloadDir => {
                let raw = modal.input.value().trim();
                if raw.is_empty() {
                    self.modal = Some(Modal {
                        error: Some("请输入目录路径".into()),
                        ..modal
                    });
                    return;
                }
                let dir = PathBuf::from(raw);
                if let Err(e) = std::fs::create_dir_all(&dir) {
                    self.modal = Some(Modal {
                        error: Some(format!("无法创建目录：{e}")),
                        ..modal
                    });
                    return;
                }
                self.download_dir = dir.clone();
                self.send(Command::SetDownloadDir { dir: dir.clone() });
                let saved = PersistedConfig {
                    server_url: self.server_url.clone(),
                    download_dir: Some(dir.clone()),
                };
                if let Err(e) = config::save(&saved) {
                    self.error_banner = Some(format!("保存接收目录配置失败：{e}"));
                }
                self.push_log(LogLevel::Info, format!("接收目录已更新：{}", dir.display()));
                self.set_toast("接收目录已更新");
            }
        }
    }

    // -----------------------------------------------------------------------
    // Actions
    // -----------------------------------------------------------------------

    fn accept_offer(&mut self) {
        match self.pending_offer_id() {
            Some(transfer_id) => {
                self.send(Command::AcceptOffer { transfer_id });
                self.set_toast("已接受，开始接收");
            }
            None => self.set_toast("当前没有待确认的文件请求"),
        }
    }

    fn accept_rest(&mut self) {
        if self.pending_offer_id().is_some() {
            self.send(Command::AcceptRest);
            self.set_toast("已接受并自动接收本批剩余文件");
        } else {
            self.set_toast("当前没有待确认的文件请求");
        }
    }

    fn reject_offer(&mut self) {
        match self.pending_offer_id() {
            Some(transfer_id) => {
                self.send(Command::RejectOffer { transfer_id });
                self.set_toast("已拒绝文件请求");
            }
            None => self.set_toast("当前没有待确认的文件请求"),
        }
    }

    fn cancel_transfer(&mut self) {
        if self.can_cancel() {
            self.send(Command::CancelTransfer);
            self.push_log(LogLevel::Warn, "已请求取消当前传输");
        } else {
            self.set_toast("当前没有可取消的传输");
        }
    }

    fn leave_room(&mut self) {
        if matches!(self.room, RoomStatus::None) {
            self.set_toast("当前不在任何房间");
            return;
        }
        self.send(Command::Leave);
        self.push_log(LogLevel::Info, "正在离开房间");
    }

    fn reconnect(&mut self) {
        self.send(Command::Reconnect);
        self.error_banner = None;
        self.push_log(LogLevel::Info, "正在重新连接信令服务器");
    }

    fn scroll_logs(&mut self, delta: isize) {
        let max = self.logs.len().saturating_sub(1);
        let cur = self.log_scroll.min(max) as isize;
        let next = (cur + delta).clamp(0, max as isize) as usize;
        self.log_scroll = next;
    }

    fn restart_engine(&mut self, server_url: String) {
        // Close the old engine's command channel and let its thread finish in
        // the background so switching from an unreachable server never blocks.
        if let Some(old) = self.engine.take() {
            std::thread::spawn(move || drop(old));
        }
        self.server_url = server_url.clone();
        self.signaling = SignalingState::Connecting;
        self.nat_report = None;
        self.peer_id = None;
        self.room = RoomStatus::None;
        self.phase = ConnectionPhase::Idle;
        self.relay_reason = None;
        self.turn_ever_used = false;
        self.transfer = None;
        self.error_banner = None;
        self.spawn_engine();
        self.push_log(LogLevel::Info, format!("已切换信令服务器：{server_url}"));
        self.set_toast(format!("已切换至 {server_url}"));
    }
}

/// Split a path list on whitespace while honoring double quotes, so paths
/// containing spaces can be entered as `"C:\my files\a.bin" b.bin`.
pub fn parse_paths(input: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut has_token = false;
    for c in input.chars() {
        match c {
            '"' => {
                in_quotes = !in_quotes;
                has_token = true;
            }
            c if c.is_whitespace() && !in_quotes => {
                if has_token {
                    out.push(PathBuf::from(std::mem::take(&mut cur)));
                    has_token = false;
                }
            }
            c => {
                cur.push(c);
                has_token = true;
            }
        }
    }
    if has_token {
        out.push(PathBuf::from(cur));
    }
    out.into_iter().filter(|p| !p.as_os_str().is_empty()).collect()
}

pub fn format_eta(secs: u64) -> String {
    if secs >= 3600 {
        format!("{:02}:{:02}:{:02}", secs / 3600, (secs % 3600) / 60, secs % 60)
    } else {
        format!("{:02}:{:02}", secs / 60, secs % 60)
    }
}

pub fn format_size(bytes: u64) -> String {
    format_bytes(bytes)
}

pub fn nat_color(nat: NatType) -> u32 {
    match nat {
        NatType::FullCone => crate::ui::GREEN,
        NatType::RestrictedCone => crate::ui::BLUE,
        NatType::PortRestrictedCone => crate::ui::PURPLE,
        NatType::Symmetric => crate::ui::AMBER,
        NatType::Unknown => crate::ui::TEXT_3,
    }
}

pub fn transfer_state_colors(state: TransferState) -> (u32, u32) {
    match state {
        TransferState::Preparing | TransferState::WaitingForPeer => {
            (crate::ui::BLUE, crate::ui::BLUE_BG)
        }
        TransferState::WaitingAccept => (crate::ui::AMBER_TEXT, crate::ui::AMBER_BG),
        TransferState::Sending => (crate::ui::ACCENT_SOFT, crate::ui::ACCENT_BG),
        TransferState::Receiving => (crate::ui::BLUE, crate::ui::BLUE_BG),
        TransferState::Verifying => (crate::ui::PURPLE, crate::ui::PURPLE_BG),
        TransferState::Completed => (crate::ui::GREEN, crate::ui::GREEN_BG),
        TransferState::Rejected | TransferState::Canceled => {
            (crate::ui::TEXT_2, crate::ui::BG_CARD_ALT)
        }
        TransferState::Failed => (crate::ui::RED, crate::ui::RED_BG),
    }
}

pub fn level_color(level: LogLevel) -> u32 {
    match level {
        LogLevel::Info => crate::ui::TEXT_2,
        LogLevel::Success => 0x86EFAC,
        LogLevel::Warn => crate::ui::AMBER_TEXT,
        LogLevel::Error => 0xFCA5A5,
    }
}

pub fn room_role_label(role: RoomRole) -> &'static str {
    match role {
        RoomRole::Host => "房主",
        RoomRole::Guest => "访客",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_quoted_and_plain_paths() {
        let paths = parse_paths(r#"a.bin "C:\my files\b c.bin"  d.bin"#);
        assert_eq!(
            paths,
            vec![
                PathBuf::from("a.bin"),
                PathBuf::from(r"C:\my files\b c.bin"),
                PathBuf::from("d.bin")
            ]
        );
        assert!(parse_paths("   ").is_empty());
        assert_eq!(parse_paths(r#""quoted only""#), vec![PathBuf::from("quoted only")]);
    }
}
