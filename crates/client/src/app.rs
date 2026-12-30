//! The GPUI application: state projection of engine events plus the dark
//! dashboard layout modelled after the reference screenshot.

use std::path::PathBuf;
use std::sync::mpsc::{Receiver, TryRecvError};
use std::time::{Duration, Instant};

use chrono::Local;
use gpui::{
    ClipboardItem, Context, Div, FocusHandle, FontWeight, IntoElement, KeyDownEvent, MouseButton,
    MouseDownEvent, MouseMoveEvent, MouseUpEvent, Pixels, Render, SharedString, Window,
    WindowControlArea, div, img, prelude::*, px, relative, rgb, rgba,
};
use punch_core::{
    Command, ConnectionPhase, CoreEvent, Direction, Engine, EngineConfig, LogLevel, PathMode,
    RelayReason, RoomRole, RoomStatus, SignalingState, TransferRecord, TransferSnapshot,
    TransferState, i18n, t, tf,
};
use punch_proto::{NatReport, NatType, PeerInfo, is_valid_room_code, normalize_room_code};

use punch_core::config::{self, DEFAULT_SERVER_URL, PersistedConfig};
use crate::text_field::{FieldGeometry, FieldKind, FieldPaint, TextField, field_element};
use crate::theme::*;

struct LogEntry {
    time: String,
    level: LogLevel,
    message: String,
}

struct HistoryItem {
    time: String,
    record: TransferRecord,
}

/// Result sent back by the file / folder picker thread.
enum DialogResult {
    PickFiles(Option<Vec<PathBuf>>),
    PickFolder(Option<PathBuf>),
}

#[derive(Clone, Debug)]
pub struct LaunchOptions {
    pub server_url: String,
    pub name: String,
    pub download_dir: PathBuf,
    /// Files to send automatically once signaling connects (any count).
    pub auto_host: Vec<PathBuf>,
    pub auto_join: Option<String>,
    pub force_relay: bool,
    pub preferred_room: Option<String>,
    pub auto_accept: bool,
}

pub struct AppView {
    engine: Option<Engine>,
    rx: Receiver<CoreEvent>,
    server_url: String,
    name: String,
    download_dir: PathBuf,
    force_relay: bool,
    auto_accept: bool,
    preferred_room: Option<String>,
    room_focus: FocusHandle,
    server_focus: FocusHandle,
    server_modal_open: bool,
    server_field: TextField,
    server_geom: FieldGeometry,
    server_error: Option<String>,

    signaling: SignalingState,
    nat_report: Option<NatReport>,
    peer_id: Option<u64>,

    room: RoomStatus,
    phase: ConnectionPhase,
    relay_reason: Option<RelayReason>,
    turn_ever_used: bool,

    transfer: Option<TransferSnapshot>,
    history: Vec<HistoryItem>,
    logs: Vec<LogEntry>,
    error_banner: Option<String>,
    toast: Option<(String, Instant)>,
    room_field: TextField,
    room_geom: FieldGeometry,
    /// Field currently receiving a mouse-drag selection.
    drag_field: Option<FieldKind>,
    /// Instant the caret blink cycle was last reset (typing / click / focus).
    caret_epoch: Instant,
    /// Cached caret visibility for the current blink half-cycle.
    caret_visible: bool,
    /// True while a text field owns keyboard focus (updated during render).
    editing_active: bool,
    /// Result channel of the native file / folder picker running on its own thread.
    dialog_rx: Option<Receiver<DialogResult>>,
    auto_host: Vec<PathBuf>,
    auto_join: Option<String>,
    auto_actions_done: bool,
}

impl AppView {
    pub fn new(cx: &mut Context<Self>, opts: LaunchOptions) -> Self {
        let mut cfg = EngineConfig::new(
            opts.server_url.clone(),
            opts.name.clone(),
            opts.download_dir.clone(),
        );
        cfg.force_relay = opts.force_relay;
        cfg.preferred_room = opts.preferred_room.clone();
        cfg.auto_accept = opts.auto_accept;
        let (tx, rx) = std::sync::mpsc::channel();
        let engine = Engine::start(cfg, tx);
        let room_focus = cx.focus_handle();
        let server_focus = cx.focus_handle();
        let server_url = opts.server_url;
        let download_dir = opts.download_dir;

        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor()
                    .timer(Duration::from_millis(33))
                    .await;
                if this
                    .update(cx, |view, cx| view.drain_events(cx))
                    .is_err()
                {
                    break;
                }
            }
        })
        .detach();

        Self {
            engine: Some(engine),
            rx,
            server_url,
            name: opts.name,
            download_dir,
            force_relay: opts.force_relay,
            auto_accept: opts.auto_accept,
            preferred_room: opts.preferred_room,
            room_focus,
            server_focus,
            server_modal_open: false,
            server_field: TextField::new(),
            server_geom: FieldGeometry::new(),
            server_error: None,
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
            error_banner: None,
            toast: None,
            room_field: TextField::new(),
            room_geom: FieldGeometry::new(),
            drag_field: None,
            caret_epoch: Instant::now(),
            caret_visible: true,
            editing_active: false,
            dialog_rx: None,
            auto_host: opts.auto_host,
            auto_join: opts.auto_join,
            auto_actions_done: false,
        }
    }

    /// Reference to the initial focus target so `main` can focus the room box.
    pub fn room_focus(&self) -> FocusHandle {
        self.room_focus.clone()
    }

    // -----------------------------------------------------------------------
    // Engine event projection
    // -----------------------------------------------------------------------

    /// Collect the outcome of a native dialog that was shown on a helper thread.
    fn poll_dialog(&mut self, changed: &mut bool) {
        let Some(rx) = &self.dialog_rx else {
            return;
        };
        match rx.try_recv() {
            Ok(DialogResult::PickFiles(picked)) => {
                self.dialog_rx = None;
                if let Some(paths) = picked {
                    let paths: Vec<PathBuf> = paths
                        .into_iter()
                        .filter(|p| !p.as_os_str().is_empty())
                        .collect();
                    if !paths.is_empty() {
                        self.error_banner = None;
                        self.send(Command::HostBatch { paths });
                        *changed = true;
                    }
                }
            }
            Ok(DialogResult::PickFolder(picked)) => {
                self.dialog_rx = None;
                if let Some(dir) = picked {
                    self.download_dir = dir.clone();
                    self.send(Command::SetDownloadDir { dir });
                    // Remember the choice across restarts.
                    let saved = PersistedConfig {
                        server_url: self.server_url.clone(),
                        download_dir: Some(self.download_dir.clone()),
                        language: Some(i18n::current()),
                    };
                    if let Err(e) = config::save(&saved) {
                        self.error_banner = Some(tf!(
                            "保存接收目录配置失败：{e}",
                            "Failed to save download directory: {e}"
                        ));
                    }
                    self.toast = Some((
                        t!("接收目录已更新", "Download directory updated").to_string(),
                        Instant::now(),
                    ));
                    *changed = true;
                }
            }
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => {
                self.dialog_rx = None;
            }
        }
    }

    fn drain_events(&mut self, cx: &mut Context<Self>) {
        let mut changed = false;
        loop {
            match self.rx.try_recv() {
                Ok(ev) => {
                    self.apply_event(ev);
                    changed = true;
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => break,
            }
        }
        if let Some((_, at)) = &self.toast {
            if at.elapsed() > Duration::from_millis(1800) {
                self.toast = None;
                changed = true;
            }
        }
        self.poll_dialog(&mut changed);
        // Blink the caret while a field is focused: 530 ms on / 530 ms off.
        if self.editing_active {
            let visible = self.caret_epoch.elapsed().as_millis() % 1060 < 530;
            if visible != self.caret_visible {
                self.caret_visible = visible;
                changed = true;
            }
        } else if !self.caret_visible {
            self.caret_visible = true;
            changed = true;
        }
        if changed {
            cx.notify();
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
                            if let Some(engine) = &self.engine {
                                engine.send(Command::HostBatch { paths });
                            }
                        } else if let Some(room) = self.auto_join.take() {
                            if let Some(code) = normalize_room_code(&room) {
                                self.room_field.set_text(code.clone());
                                if let Some(engine) = &self.engine {
                                    engine.send(Command::Join { room: code });
                                }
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
                let time = Local::now().format("%H:%M:%S").to_string();
                self.logs.push(LogEntry {
                    time,
                    level,
                    message,
                });
                if self.logs.len() > 200 {
                    let drop = self.logs.len() - 200;
                    self.logs.drain(0..drop);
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

    fn send(&self, cmd: Command) {
        if let Some(engine) = &self.engine {
            engine.send(cmd);
        }
    }

    fn signaling_connected(&self) -> bool {
        matches!(self.signaling, SignalingState::Connected { .. })
    }

    fn room_code(&self) -> Option<String> {
        match &self.room {
            RoomStatus::Joining { room, .. }
            | RoomStatus::Waiting { room }
            | RoomStatus::Paired { room, .. } => Some(room.clone()),
            RoomStatus::None => None,
        }
    }

    fn peer(&self) -> Option<&PeerInfo> {
        match &self.room {
            RoomStatus::Paired { peer, .. } => Some(peer),
            _ => None,
        }
    }

    fn path_mode(&self) -> Option<PathMode> {
        self.phase.path()
    }

    fn is_relay_active(&self) -> bool {
        matches!(
            self.phase,
            ConnectionPhase::RelayRequested { .. }
                | ConnectionPhase::RelayConnecting { .. }
                | ConnectionPhase::RelayConnected { .. }
        )
    }

    /// Sending is possible when no room exists yet (a new room is created) or
    /// when the session is still in a paired room after a previous transfer
    /// (the same room/path is reused; either side may send).
    fn can_host(&self) -> bool {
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

    fn can_join(&self) -> bool {
        self.signaling_connected() && matches!(self.room, RoomStatus::None)
    }

    fn in_paired_room(&self) -> bool {
        matches!(self.room, RoomStatus::Paired { .. })
    }

    fn nat_type(&self) -> Option<NatType> {
        self.nat_report.as_ref().map(|r| r.nat)
    }

    fn phase_short(&self) -> (&'static str, u32) {
        match &self.phase {
            ConnectionPhase::Idle => (t!("空闲", "Idle"), TEXT_3),
            ConnectionPhase::WaitingForPeer { .. } => {
                (t!("等待对端加入房间", "Waiting for peer to join"), ACCENT)
            }
            ConnectionPhase::ExchangingCandidates => {
                (t!("交换候选地址", "Exchanging candidates"), BLUE)
            }
            ConnectionPhase::Punching => (t!("UDP 打洞中", "UDP punching"), BLUE),
            ConnectionPhase::DirectConnected { .. } => {
                (t!("P2P 直连已建立", "P2P direct connected"), GREEN)
            }
            ConnectionPhase::RelayRequested { .. } => {
                (t!("正在申请 TURN 中继", "Requesting TURN relay"), AMBER)
            }
            ConnectionPhase::RelayConnecting { .. } => {
                (t!("正在绑定 TURN 中继", "Binding TURN relay"), AMBER)
            }
            ConnectionPhase::RelayConnected { .. } => {
                (t!("TURN 中继已连通", "TURN relay connected"), AMBER)
            }
        }
    }

    /// Switch between Chinese and English and persist the choice.
    fn toggle_language(&mut self, cx: &mut Context<Self>) {
        i18n::toggle();
        let saved = PersistedConfig {
            server_url: self.server_url.clone(),
            download_dir: Some(self.download_dir.clone()),
            language: Some(i18n::current()),
        };
        if let Err(e) = config::save(&saved) {
            self.error_banner = Some(tf!(
                "保存语言配置失败：{e}",
                "Failed to save language setting: {e}"
            ));
        }
        cx.notify();
    }

    fn set_toast(&mut self, text: impl Into<String>, cx: &mut Context<Self>) {
        self.toast = Some((text.into(), Instant::now()));
        cx.notify();
    }

    // -----------------------------------------------------------------------
    // Interaction handlers
    // -----------------------------------------------------------------------

    fn pick_and_host(&mut self, cx: &mut Context<Self>) {
        if !self.can_host() {
            return;
        }
        if self.dialog_rx.is_some() {
            self.set_toast(t!("文件选择窗口已打开", "File dialog is already open"), cx);
            return;
        }
        let dialog_title = t!("选择要发送的文件（可多选）", "Choose files to send (multiple allowed)");
        let (tx, rx) = std::sync::mpsc::channel();
        // Native Windows dialogs run a modal message loop and initialize COM on the
        // calling thread. Doing that on GPUI's UI thread re-enters the window procedure
        // while the view is being updated and crashes the process, so the dialog runs
        // on a dedicated STA thread and reports back through this channel.
        std::thread::spawn(move || {
            let picked = rfd::FileDialog::new()
                .set_title(dialog_title)
                .pick_files();
            let _ = tx.send(DialogResult::PickFiles(picked));
        });
        self.dialog_rx = Some(rx);
        cx.notify();
    }

    fn perform_join(&mut self, cx: &mut Context<Self>) {
        if !self.can_join() {
            return;
        }
        let Some(code) = normalize_room_code(self.room_field.text()) else {
            self.error_banner = Some(
                t!(
                    "请输入完整的 6 位房间码（字母数字，不含 0/O/1/I）",
                    "Enter the complete 6-character room code (letters/digits, excluding 0/O/1/I)"
                )
                .into(),
            );
            cx.notify();
            return;
        };
        self.error_banner = None;
        self.room_field.set_text(code.clone());
        self.reset_caret_blink();
        self.send(Command::Join { room: code });
        cx.notify();
    }

    fn pick_download_dir(&mut self, cx: &mut Context<Self>) {
        if self.dialog_rx.is_some() {
            self.set_toast(t!("文件选择窗口已打开", "File dialog is already open"), cx);
            return;
        }
        let dialog_title = t!("选择接收文件保存目录", "Choose download directory");
        let (tx, rx) = std::sync::mpsc::channel();
        // See `pick_and_host` for why the dialog must not run on the UI thread.
        std::thread::spawn(move || {
            let picked = rfd::FileDialog::new()
                .set_title(dialog_title)
                .pick_folder();
            let _ = tx.send(DialogResult::PickFolder(picked));
        });
        self.dialog_rx = Some(rx);
        cx.notify();
    }

    fn copy_text(&mut self, text: String, toast: &str, cx: &mut Context<Self>) {
        cx.write_to_clipboard(ClipboardItem::new_string(text));
        self.set_toast(toast.to_string(), cx);
    }

    fn open_server_modal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.server_field.set_text(self.server_url.clone());
        self.server_error = None;
        self.server_modal_open = true;
        self.drag_field = None;
        self.reset_caret_blink();
        window.focus(&self.server_focus, cx);
        cx.notify();
    }

    fn close_server_modal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.server_modal_open = false;
        self.server_error = None;
        self.drag_field = None;
        window.focus(&self.room_focus, cx);
        cx.notify();
    }

    // -----------------------------------------------------------------------
    // Text field helpers (room code + server address)
    // -----------------------------------------------------------------------

    fn reset_caret_blink(&mut self) {
        self.caret_epoch = Instant::now();
        self.caret_visible = true;
    }

    fn field(&self, kind: FieldKind) -> &TextField {
        match kind {
            FieldKind::Room => &self.room_field,
            FieldKind::Server => &self.server_field,
        }
    }

    fn field_mut(&mut self, kind: FieldKind) -> &mut TextField {
        match kind {
            FieldKind::Room => &mut self.room_field,
            FieldKind::Server => &mut self.server_field,
        }
    }

    fn geom(&self, kind: FieldKind) -> FieldGeometry {
        match kind {
            FieldKind::Room => self.room_geom.clone(),
            FieldKind::Server => self.server_geom.clone(),
        }
    }

    fn focus_field(&self, kind: FieldKind, window: &mut Window, cx: &mut Context<Self>) {
        match kind {
            FieldKind::Room => window.focus(&self.room_focus, cx),
            FieldKind::Server => window.focus(&self.server_focus, cx),
        }
    }

    /// Map a window-space pointer x to a caret byte index inside the field.
    fn pointer_index(&self, kind: FieldKind, pointer_x: Pixels, window: &Window) -> usize {
        let field = self.field(kind);
        self.geom(kind)
            .hit_index(kind, field.text(), window, pointer_x)
    }

    fn on_field_mouse_down(
        &mut self,
        kind: FieldKind,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if kind == FieldKind::Server && !self.server_modal_open {
            return;
        }
        self.focus_field(kind, window, cx);
        self.reset_caret_blink();
        let index = self.pointer_index(kind, event.position.x, window);
        let extend = event.modifiers.shift;
        {
            let field = self.field_mut(kind);
            if event.click_count >= 2 {
                field.select_all();
            } else {
                field.click(index, extend);
            }
        }
        // A single click starts a drag selection anchored at the click point;
        // a double click selects everything and does not drag.
        self.drag_field = if event.click_count >= 2 {
            None
        } else {
            Some(kind)
        };
        cx.notify();
    }

    fn on_pointer_move(
        &mut self,
        event: &MouseMoveEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(kind) = self.drag_field else {
            return;
        };
        if kind == FieldKind::Server && !self.server_modal_open {
            self.drag_field = None;
            return;
        }
        let index = self.pointer_index(kind, event.position.x, window);
        let field = self.field_mut(kind);
        let before = field.cursor();
        field.drag_to(index);
        if field.cursor() != before {
            self.reset_caret_blink();
            cx.notify();
        }
    }

    /// End a drag selection started by `on_field_mouse_down`.
    fn end_drag_selection(&mut self) {
        self.drag_field = None;
    }

    /// Reset transient input state after the text changed.
    fn after_edit(&mut self, kind: FieldKind, cx: &mut Context<Self>) {
        if kind == FieldKind::Server {
            self.server_error = None;
        } else {
            self.error_banner = None;
        }
        self.reset_caret_blink();
        cx.notify();
    }

    fn on_field_key_down(
        &mut self,
        kind: FieldKind,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let ks = &event.keystroke;
        let ctrl = ks.modifiers.control || ks.modifiers.platform;
        let shift = ks.modifiers.shift;
        let key = ks.key.as_str();

        match key {
            "enter" => {
                match kind {
                    FieldKind::Room => self.perform_join(cx),
                    FieldKind::Server => self.save_server_settings(window, cx),
                }
                return;
            }
            "escape" => {
                match kind {
                    FieldKind::Room => {
                        if !self.room_field.is_empty() {
                            self.room_field.clear();
                            self.drag_field = None;
                            self.reset_caret_blink();
                            cx.notify();
                        }
                    }
                    FieldKind::Server => self.close_server_modal(window, cx),
                }
                return;
            }
            _ => {}
        }

        // Clipboard shortcuts.
        if ctrl && key.eq_ignore_ascii_case("a") {
            self.field_mut(kind).select_all();
            self.reset_caret_blink();
            cx.notify();
            return;
        }
        if ctrl && key.eq_ignore_ascii_case("c") {
            if let Some(text) = self.field(kind).selected_text().map(str::to_string) {
                cx.write_to_clipboard(ClipboardItem::new_string(text));
            }
            return;
        }
        if ctrl && key.eq_ignore_ascii_case("x") {
            if let Some(text) = self.field_mut(kind).cut() {
                cx.write_to_clipboard(ClipboardItem::new_string(text));
                self.after_edit(kind, cx);
            }
            return;
        }
        if ctrl && key.eq_ignore_ascii_case("v") {
            if let Some(text) = cx.read_from_clipboard().and_then(|item| item.text()) {
                if self.field_mut(kind).insert_str(&text, kind) {
                    self.after_edit(kind, cx);
                }
            }
            return;
        }

        match key {
            "left" | "right" | "home" | "end" => {
                let field = self.field_mut(kind);
                match key {
                    "left" => {
                        if ctrl {
                            field.move_word_left(shift);
                        } else {
                            field.move_left(shift);
                        }
                    }
                    "right" => {
                        if ctrl {
                            field.move_word_right(shift);
                        } else {
                            field.move_right(shift);
                        }
                    }
                    "home" => field.move_home(shift),
                    "end" => field.move_end(shift),
                    _ => {}
                }
                self.reset_caret_blink();
                cx.notify();
                return;
            }
            "backspace" => {
                let changed = if ctrl {
                    self.field_mut(kind).delete_word_back()
                } else {
                    self.field_mut(kind).backspace(kind)
                };
                if changed {
                    self.after_edit(kind, cx);
                }
                return;
            }
            "delete" => {
                let changed = if ctrl {
                    self.field_mut(kind).delete_word_forward()
                } else {
                    self.field_mut(kind).delete_forward()
                };
                if changed {
                    self.after_edit(kind, cx);
                }
                return;
            }
            _ => {}
        }

        if ctrl || ks.modifiers.alt {
            return;
        }

        if let Some(text) = &ks.key_char {
            let mut changed = false;
            for ch in text.chars() {
                if !ch.is_control() && self.field_mut(kind).insert_char(ch, kind) {
                    changed = true;
                }
            }
            if changed {
                self.after_edit(kind, cx);
            }
        }
    }

    /// Validate, persist and (if it changed) reconnect to the configured server.
    fn save_server_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let normalized = match config::normalize_server_url(self.server_field.text()) {
            Ok(url) => url,
            Err(e) => {
                self.server_error = Some(e);
                cx.notify();
                return;
            }
        };
        let saved = PersistedConfig {
            server_url: normalized.clone(),
            download_dir: Some(self.download_dir.clone()),
            language: Some(i18n::current()),
        };
        if let Err(e) = config::save(&saved) {
            self.server_error = Some(tf!("保存配置失败：{e}", "Failed to save config: {e}"));
            cx.notify();
            return;
        }
        self.server_modal_open = false;
        self.server_error = None;
        self.drag_field = None;
        self.server_field.set_text(normalized.clone());
        self.reset_caret_blink();
        window.focus(&self.room_focus, cx);
        if normalized == self.server_url {
            let time = Local::now().format("%H:%M:%S").to_string();
            self.logs.push(LogEntry {
                time,
                level: LogLevel::Info,
                message: tf!("信令服务器配置已保存：{normalized}", "Signaling server saved: {normalized}"),
            });
            self.set_toast(t!("服务器配置已保存", "Server settings saved"), cx);
            return;
        }
        self.restart_engine(normalized, cx);
    }

    fn restart_engine(&mut self, server_url: String, cx: &mut Context<Self>) {
        // Close the old engine's command channel and let its thread finish in the
        // background, so switching away from an unreachable server never freezes the UI.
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
        self.room_field.clear();
        self.drag_field = None;

        let mut cfg = EngineConfig::new(
            server_url.clone(),
            self.name.clone(),
            self.download_dir.clone(),
        );
        cfg.force_relay = self.force_relay;
        cfg.auto_accept = self.auto_accept;
        cfg.preferred_room = self.preferred_room.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        self.engine = Some(Engine::start(cfg, tx));
        self.rx = rx;

        let time = Local::now().format("%H:%M:%S").to_string();
        self.logs.push(LogEntry {
            time,
            level: LogLevel::Info,
            message: tf!("已切换信令服务器：{server_url}", "Signaling server switched: {server_url}"),
        });
        self.set_toast(tf!("已切换至 {server_url}", "Switched to {server_url}"), cx);
    }

    // -----------------------------------------------------------------------
    // Render: top bar / status bar
    // -----------------------------------------------------------------------

    fn render_top_bar(&self, cx: &mut Context<Self>) -> Div {
        let (sig_text, sig_color) = match &self.signaling {
            SignalingState::Connecting => (t!("信令连接中", "Signal · Connecting"), BLUE),
            SignalingState::Connected { .. } => (t!("信令已连接", "Signal · Connected"), GREEN),
            SignalingState::Disconnected { .. } => (t!("信令已断开", "Signal · Offline"), RED),
        };

        // Right-hand status cluster (everything before the window buttons).
        let mut right = div().flex().items_center().gap(px(8.)).h_full().pr(px(6.)).flex_none();
        right = right.child(chip_with_dot(sig_text, sig_color));
        if let Some(nat) = self.nat_type() {
            right = right.child(chip_with_dot(
                format!("NAT · {}", i18n::nat_label(nat)),
                nat_color(nat),
            ));
        }
        if self.is_relay_active() {
            right = right.child(pill(t!("TURN 中继兜底", "TURN Fallback"), AMBER_TEXT, AMBER_BG));
        }
        if let Some((toast, _)) = &self.toast {
            right = right.child(
                div()
                    .px(px(10.))
                    .py(px(4.))
                    .rounded(px(6.))
                    .bg(rgb(ACCENT_BG))
                    .border_1()
                    .border_color(rgb(ACCENT_BORDER))
                    .text_color(rgb(ACCENT_SOFT))
                    .text_size(px(11.))
                    .child(toast.clone()),
            );
        }
        if !self.signaling_connected() {
            right = right.child(
                div()
                    .id("reconnect-btn")
                    .flex()
                    .items_center()
                    .px(px(11.))
                    .py(px(5.))
                    .rounded(px(7.))
                    .bg(rgb(ACCENT))
                    .text_color(rgb(0x05201D))
                    .text_size(px(11.5))
                    .font_weight(FontWeight::SEMIBOLD)
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(0x5EEAD4)))
                    .child(t!("重新连接", "Reconnect"))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.error_banner = None;
                        this.send(Command::Reconnect);
                        cx.notify();
                    })),
            );
        }

        // Language switch: shows the language it will switch to.
        let lang_label = t!("EN", "中文");
        let lang_btn = div()
            .id("lang-toggle")
            .flex()
            .items_center()
            .justify_center()
            .px(px(10.))
            .py(px(5.))
            .rounded(px(7.))
            .bg(rgb(BG_CARD))
            .border_1()
            .border_color(rgb(BORDER))
            .text_size(px(11.))
            .font_weight(FontWeight::SEMIBOLD)
            .text_color(rgb(TEXT_2))
            .cursor_pointer()
            .hover(|s| s.bg(rgb(BG_HOVER)).text_color(rgb(ACCENT_SOFT)))
            .child(lang_label)
            .on_click(cx.listener(|this, _, _, cx| this.toggle_language(cx)));

        // Brand block doubles as a drag handle for the frameless window.
        let brand = div()
            .flex()
            .items_center()
            .gap(px(9.))
            .h_full()
            .pl(px(14.))
            .pr(px(8.))
            .flex_none()
            .window_control_area(WindowControlArea::Drag)
            .child(img("icons/app.png").size(px(28.)).rounded(px(8.)))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(0.5))
                    .child(
                        div()
                            .text_size(px(13.5))
                            .line_height(px(17.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT))
                            .child(t!("UDP 打洞传输", "UDP File Transfer")),
                    )
                    .child(
                        div()
                            .text_size(px(8.5))
                            .line_height(px(11.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT_3))
                            .child("P2P FILE TRANSFER · TURN FALLBACK"),
                    ),
            );

        let workspace = div()
            .flex()
            .items_center()
            .gap(px(6.))
            .px(px(9.))
            .py(px(4.))
            .rounded(px(7.))
            .bg(rgb(BG_CARD))
            .border_1()
            .border_color(rgb(BORDER_SOFT))
            .flex_none()
            .child(dot(ACCENT, 5.0))
            .child(
                div()
                    .text_size(px(11.))
                    .text_color(rgb(TEXT_2))
                    .child(t!("传输工作台", "Transfer Workspace")),
            );

        // Embedded window controls (replace the native Windows caption buttons).
        let min_btn = div()
            .id("win-min")
            .flex()
            .items_center()
            .justify_center()
            .w(px(46.))
            .h_full()
            .flex_none()
            .cursor_pointer()
            .text_color(rgb(TEXT_2))
            .text_size(px(12.))
            .hover(|s| s.bg(rgb(0x1C232B)).text_color(rgb(TEXT)))
            .child("—")
            .on_click(cx.listener(|_, _, window, _| {
                window.minimize_window();
            }));
        let fullscreen_btn = div()
            .id("win-fullscreen")
            .flex()
            .items_center()
            .justify_center()
            .w(px(46.))
            .h_full()
            .flex_none()
            .cursor_pointer()
            .text_color(rgb(TEXT_2))
            .text_size(px(14.))
            .hover(|s| s.bg(rgb(0x1C232B)).text_color(rgb(TEXT)))
            .child("⛶")
            .on_click(cx.listener(|_, _, window, cx| {
                window.toggle_fullscreen();
                cx.notify();
            }));
        let close_btn = div()
            .id("win-close")
            .flex()
            .items_center()
            .justify_center()
            .w(px(46.))
            .h_full()
            .flex_none()
            .cursor_pointer()
            .text_color(rgb(TEXT_2))
            .text_size(px(13.))
            .hover(|s| s.bg(rgb(0xE81123)).text_color(rgb(0xFFFFFF)))
            .child("✕")
            .on_click(cx.listener(|_, _, window, cx| {
                window.remove_window();
                cx.quit();
            }));

        div()
            .flex()
            .flex_none()
            .items_center()
            .h(px(48.))
            .bg(rgb(BG_SIDEBAR))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(brand)
            .child(div().w(px(1.)).h(px(20.)).bg(rgb(BORDER)).flex_none())
            .child(div().pl(px(10.)).child(workspace))
            // Flexible empty strip: dragging here moves the frameless window,
            // double-clicking maximizes/restores it through the OS hit-test.
            .child(
                div()
                    .flex_1()
                    .h_full()
                    .window_control_area(WindowControlArea::Drag),
            )
            .child(lang_btn)
            .child(right)
            .child(
                div()
                    .flex()
                    .items_center()
                    .h_full()
                    .flex_none()
                    .child(min_btn)
                    .child(fullscreen_btn)
                    .child(close_btn),
            )
    }

    fn render_server_modal(
        &self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> gpui::Stateful<Div> {
        let focused = self.server_focus.is_focused(window);
        let config_hint = config::config_path()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| t!("无法确定配置目录", "Cannot determine config directory").to_string());

        let mut card = div()
            .flex()
            .flex_col()
            .w(px(540.))
            .rounded(px(14.))
            .bg(rgb(BG_CARD))
            .border_1()
            .border_color(rgb(BORDER))
            .occlude()
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .px(px(18.))
                    .pt(px(15.))
                    .pb(px(4.))
                    .child(
                        div()
                            .text_size(px(15.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT))
                            .child(t!("信令服务器设置", "Signaling Server Settings")),
                    )
                    .child(
                        div()
                            .id("server-close")
                            .flex()
                            .items_center()
                            .justify_center()
                            .w(px(26.))
                            .h(px(26.))
                            .rounded(px(6.))
                            .text_size(px(12.))
                            .text_color(rgb(TEXT_3))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(0x1C232B)).text_color(rgb(TEXT)))
                            .child("✕")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.close_server_modal(window, cx);
                            })),
                    ),
            )
            .child(
                div()
                    .px(px(18.))
                    .pb(px(12.))
                    .text_size(px(11.5))
                    .line_height(px(18.))
                    .text_color(rgb(TEXT_2))
                    .child(t!(
                        "配置用于房间配对与候选地址交换的 WebSocket 地址。保存后立即生效，并记入本地配置文件，下次启动自动使用。",
                        "WebSocket address used for room pairing and candidate exchange. Changes take effect immediately, are saved to the local config file, and are reused on the next launch."
                    )),
            )
            .child(
                div()
                    .px(px(18.))
                    .flex()
                    .flex_col()
                    .gap(px(7.))
                    .child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .child(t!("服务器地址", "Server Address")),
                    )
                    .child(
                        div()
                            .id("server-input")
                            .w_full()
                            .h(px(42.))
                            .flex()
                            .items_center()
                            .px(px(12.))
                            .rounded(px(8.))
                            .bg(rgb(BG_INPUT))
                            .border_1()
                            .border_color(rgb(if focused { ACCENT } else { BORDER }))
                            .overflow_hidden()
                            .track_focus(&self.server_focus)
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|this, event: &MouseDownEvent, window, cx| {
                                    this.on_field_mouse_down(FieldKind::Server, event, window, cx);
                                }),
                            )
                            .on_mouse_move(cx.listener(
                                |this, event: &MouseMoveEvent, window, cx| {
                                    this.on_pointer_move(event, window, cx);
                                },
                            ))
                            .on_mouse_up(
                                MouseButton::Left,
                                cx.listener(|this, _: &MouseUpEvent, _, _| {
                                    this.end_drag_selection();
                                }),
                            )
                            .on_mouse_up_out(
                                MouseButton::Left,
                                cx.listener(|this, _: &MouseUpEvent, _, _| {
                                    this.end_drag_selection();
                                }),
                            )
                            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                                this.on_field_key_down(FieldKind::Server, event, window, cx);
                            }))
                            .child(field_element(
                                FieldPaint {
                                    kind: FieldKind::Server,
                                    focused,
                                    show_caret: focused && self.caret_visible,
                                    text: SharedString::from(self.server_field.text().to_string()),
                                    selection: self.server_field.selection(),
                                    cursor: self.server_field.cursor(),
                                },
                                self.server_geom.clone(),
                            )),
                    )
                    .child(
                        div()
                            .text_size(px(11.))
                            .line_height(px(17.))
                            .text_color(rgb(TEXT_3))
                            .child(t!(
                                "支持 ws:// 与 wss://；只填 主机:端口 时会自动补全为 ws://主机:端口/ws。按 Enter 保存，Esc 取消。",
                                "Supports ws:// and wss://; entering host:port is expanded to ws://host:port/ws. Press Enter to save, Esc to cancel."
                            )),
                    ),
            );

        if let Some(err) = &self.server_error {
            card = card.child(
                div()
                    .mx(px(18.))
                    .mt(px(10.))
                    .px(px(10.))
                    .py(px(7.))
                    .rounded(px(7.))
                    .bg(rgb(RED_BG))
                    .border_1()
                    .border_color(rgb(RED_BORDER))
                    .text_size(px(11.5))
                    .text_color(rgb(0xFECACA))
                    .child(err.clone()),
            );
        }

        card = card.child(
            div()
                .px(px(18.))
                .pt(px(10.))
                .flex()
                .items_center()
                .gap(px(6.))
                .child(
                    div()
                        .flex_none()
                        .text_size(px(10.5))
                        .text_color(rgb(TEXT_3))
                        .child(t!("配置文件", "Config File")),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .font_family(MONO_FONT)
                        .text_size(px(10.5))
                        .text_color(rgb(TEXT_3))
                        .truncate()
                        .child(config_hint),
                ),
        );

        let card = card.child(
            div()
                .flex()
                .items_center()
                .justify_between()
                .px(px(18.))
                .pt(px(14.))
                .pb(px(16.))
                .child(
                    div()
                        .id("server-reset")
                        .px(px(8.))
                        .py(px(5.))
                        .rounded(px(6.))
                        .text_size(px(11.5))
                        .text_color(rgb(TEXT_3))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(BG_HOVER)).text_color(rgb(ACCENT_SOFT)))
                        .child(t!("恢复默认地址", "Restore Default"))
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.server_field.set_text(DEFAULT_SERVER_URL);
                            this.server_error = None;
                            this.drag_field = None;
                            this.reset_caret_blink();
                            window.focus(&this.server_focus, cx);
                            cx.notify();
                        })),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .child(
                            div()
                                .id("server-cancel")
                                .px(px(14.))
                                .py(px(7.))
                                .rounded(px(8.))
                                .bg(rgb(BG_CARD_ALT))
                                .border_1()
                                .border_color(rgb(BORDER))
                                .text_size(px(12.5))
                                .text_color(rgb(TEXT_2))
                                .cursor_pointer()
                                .hover(|s| s.bg(rgb(BG_HOVER)).text_color(rgb(TEXT)))
                                .child(t!("取消", "Cancel"))
                                .on_click(cx.listener(|this, _, window, cx| {
                                    this.close_server_modal(window, cx);
                                })),
                        )
                        .child(
                            div()
                                .id("server-save")
                                .px(px(16.))
                                .py(px(7.))
                                .rounded(px(8.))
                                .bg(rgb(ACCENT))
                                .text_color(rgb(0x05201D))
                                .text_size(px(12.5))
                                .font_weight(FontWeight::SEMIBOLD)
                                .cursor_pointer()
                                .hover(|s| s.bg(rgb(0x5EEAD4)))
                                .child(t!("保存并连接", "Save & Connect"))
                                .on_click(cx.listener(|this, _, window, cx| {
                                    this.save_server_settings(window, cx);
                                })),
                        ),
                ),
        );

        // Full-window dimmed backdrop; occlude() stops clicks/hover reaching the dashboard.
        // It also carries the drag-selection handlers while the dialog is open, because
        // the blocking backdrop keeps pointer moves from reaching the dashboard root.
        div()
            .id("modal-overlay")
            .absolute()
            .top(px(0.))
            .left(px(0.))
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(rgba(0x020406D9))
            .occlude()
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, window, cx| {
                this.on_pointer_move(event, window, cx);
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _: &MouseUpEvent, _, _| {
                    this.end_drag_selection();
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(|this, _: &MouseUpEvent, _, _| {
                    this.end_drag_selection();
                }),
            )
            .child(card)
    }

    fn render_status_bar(&self) -> Div {
        let peer_txt = self
            .peer_id
            .map(|id| format!("{id:016X}"))
            .unwrap_or_else(|| "—".into());
        let nat_txt = self
            .nat_type()
            .map(i18n::nat_label)
            .unwrap_or(t!("探测中", "Detecting"));
        let right = if self.is_relay_active() {
            t!("TURN 中继兜底已触发", "TURN relay fallback active").to_string()
        } else {
            t!("UDP 打洞 · 直连优先", "UDP punching · direct first").to_string()
        };
        div()
            .flex()
            .flex_none()
            .items_center()
            .justify_between()
            .h(px(28.))
            .px(px(16.))
            .bg(rgb(BG_SIDEBAR))
            .border_t_1()
            .border_color(rgb(BORDER))
            .text_size(px(10.5))
            .text_color(rgb(TEXT_3))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(tf!("信令 {}", "Signal {}", self.server_url))
                    .child(dot(0x3B444E, 3.0))
                    .child(tf!("本机节点 {}", "Local node {}", peer_txt))
                    .child(dot(0x3B444E, 3.0))
                    .child(format!("NAT {}", nat_txt)),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(tf!("接收目录 {}", "Download dir {}", self.download_dir.display()))
                    .child(dot(0x3B444E, 3.0))
                    .child(right)
                    .child(dot(0x3B444E, 3.0))
                    .child("v0.1.0"),
            )
    }

    // -----------------------------------------------------------------------
    // Render: sidebar
    // -----------------------------------------------------------------------

    fn render_sidebar(&self, cx: &mut Context<Self>) -> Div {
        let nat = self.nat_type();
        let nat_txt = nat.map(i18n::nat_label).unwrap_or(t!("探测中", "Detecting"));
        let nat_col = nat.map(nat_color).unwrap_or(TEXT_3);
        let public_txt = self
            .nat_report
            .as_ref()
            .map(|r| r.public_addr.to_string())
            .unwrap_or_else(|| t!("正在探测...", "Detecting...").into());
        let node_txt = self
            .peer_id
            .map(|id| format!("{id:016X}"))
            .unwrap_or_else(|| "—".into());

        let sig_short = match &self.signaling {
            SignalingState::Connecting => (t!("连接中", "Connecting"), BLUE),
            SignalingState::Connected { .. } => (t!("在线", "Online"), GREEN),
            SignalingState::Disconnected { .. } => (t!("离线", "Offline"), RED),
        };

        let mut side = div()
            .id("sidebar-scroll")
            .flex()
            .flex_col()
            .flex_1()
            .min_h(px(0.))
            .overflow_y_scroll()
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .px(px(16.))
                    .pt(px(14.))
                    .pb(px(8.))
                    .child(
                        div()
                            .text_size(px(11.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT_3))
                            .child(t!("运行概览", "Overview")),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(5.))
                            .child(dot(sig_short.1, 6.0))
                            .child(
                                div()
                                    .text_size(px(10.5))
                                    .text_color(rgb(TEXT_3))
                                    .child(sig_short.0),
                            ),
                    ),
            )
            // Signaling server card
            .child(
                div()
                    .mx(px(12.))
                    .mb(px(6.))
                    .px(px(10.))
                    .py(px(8.))
                    .rounded(px(8.))
                    .bg(rgb(BG_CARD))
                    .border_1()
                    .border_color(rgb(BORDER_SOFT))
                    .flex()
                    .items_center()
                    .gap(px(9.))
                    .child(icon_tile("S", BLUE, BLUE_BG, 24.0, 6.0, 11.0))
                    .child(
                        div()
                            .flex_1()
                            .min_w(px(0.))
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .justify_between()
                                    .gap(px(8.))
                                    .child(
                                        div()
                                            .text_size(px(10.5))
                                            .text_color(rgb(TEXT_3))
                                            .child(t!("信令服务器", "Signaling Server")),
                                    )
                                    .child(
                                        div()
                                            .id("edit-server")
                                            .flex_none()
                                            .px(px(6.))
                                            .py(px(1.))
                                            .rounded(px(4.))
                                            .text_size(px(10.5))
                                            .text_color(rgb(ACCENT))
                                            .cursor_pointer()
                                            .hover(|s| s.bg(rgb(ACCENT_BG)))
                                            .child(t!("更改", "Change"))
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                this.open_server_modal(window, cx);
                                            })),
                                    ),
                            )
                            .child(
                                div()
                                    .font_family(MONO_FONT)
                                    .text_size(px(11.))
                                    .text_color(rgb(TEXT))
                                    .truncate()
                                    .child(self.server_url.clone()),
                            ),
                    ),
            )
            .child(group_header("▾", t!("本机节点", "This Node")))
            .child(info_row(
                "N",
                nat_col,
                BG_CARD_ALT,
                t!("NAT 类型", "NAT Type"),
                nat_txt.to_string(),
                nat_col,
            ))
            .child(info_row(
                "@",
                BLUE,
                BLUE_BG,
                t!("公网映射", "Public Mapping"),
                public_txt,
                TEXT,
            ))
            .child(info_row(
                "#",
                ACCENT,
                ACCENT_BG,
                t!("节点 ID", "Node ID"),
                node_txt,
                TEXT_2,
            ))
            .child(group_header("▾", t!("当前房间", "Current Room")));

        match &self.room {
            RoomStatus::None => {
                side = side.child(
                    div()
                        .px(px(16.))
                        .py(px(6.))
                        .text_size(px(11.5))
                        .text_color(rgb(TEXT_3))
                        .child(t!("尚未加入房间", "Not in a room yet")),
                );
            }
            RoomStatus::Joining { room, create } => {
                side = side.child(info_row(
                    "#",
                    BLUE,
                    BLUE_BG,
                    t!("房间码", "Room Code"),
                    room.clone(),
                    ACCENT,
                ));
                side = side.child(info_row(
                    "…",
                    BLUE,
                    BLUE_BG,
                    t!("状态", "Status"),
                    if *create {
                        t!("正在创建房间", "Creating room").into()
                    } else {
                        t!("正在加入房间", "Joining room").into()
                    },
                    BLUE,
                ));
            }
            RoomStatus::Waiting { room } => {
                side = side.child(info_row(
                    "#",
                    ACCENT,
                    ACCENT_BG,
                    t!("房间码", "Room Code"),
                    room.clone(),
                    ACCENT,
                ));
                side = side.child(info_row(
                    "…",
                    ACCENT,
                    ACCENT_BG,
                    t!("状态", "Status"),
                    t!("等待对端加入", "Waiting for peer").into(),
                    ACCENT,
                ));
            }
            RoomStatus::Paired { room, role, peer } => {
                let (path_txt, path_col) = match self.path_mode() {
                    Some(PathMode::Direct) => (t!("P2P 直连", "P2P Direct"), GREEN),
                    Some(PathMode::Relay) => (t!("TURN 中继", "TURN Relay"), AMBER),
                    None => (self.phase_short().0, BLUE),
                };
                side = side
                    .child(info_row("#", ACCENT, ACCENT_BG, t!("房间码", "Room Code"), room.clone(), ACCENT))
                    .child(info_row(
                        "◉",
                        BLUE,
                        BLUE_BG,
                        if *role == RoomRole::Host {
                            t!("对端 (访客)", "Peer (Guest)")
                        } else {
                            t!("对端 (房主)", "Peer (Host)")
                        },
                        format!("{} · {}", peer.name, i18n::nat_label(peer.nat)),
                        TEXT,
                    ))
                    .child(info_row(
                        "⇄",
                        path_col,
                        BG_CARD_ALT,
                        t!("传输路径", "Transfer Path"),
                        path_txt.to_string(),
                        path_col,
                    ));
            }
        }

        side = side.child(group_header("▾", t!("接收设置", "Receive Settings"))).child(
            div()
                .flex()
                .items_center()
                .gap(px(8.))
                .px(px(12.))
                .py(px(5.))
                .child(icon_tile("↓", BLUE, BLUE_BG, 22.0, 6.0, 11.0))
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .flex()
                        .flex_col()
                        .gap(px(1.))
                        .child(
                            div()
                                .text_size(px(11.5))
                                .text_color(rgb(TEXT_2))
                                .child(t!("保存目录", "Save Folder")),
                        )
                        .child(
                            div()
                                .text_size(px(10.5))
                                .text_color(rgb(TEXT_3))
                                .truncate()
                                .child(
                                    self.download_dir
                                        .file_name()
                                        .map(|n| format!("…/{}", n.to_string_lossy()))
                                        .unwrap_or_else(|| self.download_dir.display().to_string()),
                                ),
                        ),
                )
                .child(
                    div()
                        .id("change-dir-side")
                        .flex_none()
                        .px(px(7.))
                        .py(px(3.))
                        .rounded(px(5.))
                        .text_size(px(11.))
                        .text_color(rgb(ACCENT))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(ACCENT_BG)))
                        .child(t!("更改", "Change"))
                        .on_click(cx.listener(|this, _, _, cx| this.pick_download_dir(cx))),
                ),
        );

        side = side.child(div().flex_1().min_h(px(10.))).child(self.render_nat_legend(nat));
        div()
            .flex()
            .flex_none()
            .w(px(282.))
            .h_full()
            .bg(rgb(BG_SIDEBAR))
            .border_r_1()
            .border_color(rgb(BORDER))
            .child(side)
    }

    fn render_nat_legend(&self, current: Option<NatType>) -> Div {
        let rows: [(NatType, &'static str); 4] = [
            (NatType::FullCone, t!("全兼容，含对称型", "works with any peer, including symmetric")),
            (NatType::RestrictedCone, t!("遇对称型走 TURN", "TURN relay with symmetric peers")),
            (NatType::PortRestrictedCone, t!("遇对称型走 TURN", "TURN relay with symmetric peers")),
            (NatType::Symmetric, t!("仅全锥型可直连", "direct only with full-cone peers")),
        ];
        let mut legend = div()
            .mx(px(12.))
            .mb(px(12.))
            .p(px(12.))
            .rounded(px(10.))
            .bg(rgb(BG_CARD))
            .border_1()
            .border_color(rgb(BORDER_SOFT))
            .flex()
            .flex_col()
            .gap(px(5.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .pb(px(2.))
                    .child(
                        div()
                            .text_size(px(11.5))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT_2))
                            .child(t!("NAT 适配策略", "NAT Strategy")),
                    )
                    .child(pill(t!("TURN 兜底", "TURN Fallback"), AMBER_TEXT, AMBER_BG)),
            );
        for (nat, policy) in rows {
            let active = current == Some(nat);
            let mut row = div()
                .flex()
                .items_center()
                .gap(px(7.))
                .px(px(6.))
                .py(px(4.))
                .rounded(px(6.))
                .child(dot(nat_color(nat), 6.0))
                .child(
                    div()
                        .w(px(62.))
                        .flex_none()
                        .text_size(px(11.5))
                        .text_color(rgb(if active { TEXT } else { TEXT_2 }))
                        .child(i18n::nat_label(nat)),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .text_size(px(10.5))
                        .text_color(rgb(if active { ACCENT_SOFT } else { TEXT_3 }))
                        .truncate()
                        .child(policy),
                );
            if active {
                row = row.bg(rgb(ACCENT_BG));
            }
            legend = legend.child(row);
        }
        legend
    }

    // -----------------------------------------------------------------------
    // Render: main area
    // -----------------------------------------------------------------------

    fn render_main(&self, window: &mut Window, cx: &mut Context<Self>) -> Div {
        let mut main = div()
            .flex()
            .flex_col()
            .flex_1()
            .min_w(px(0.))
            .h_full()
            .overflow_hidden()
            .px(px(18.))
            .pt(px(16.))
            .pb(px(16.))
            .gap(px(14.))
            .bg(rgb(BG_APP));

        if let Some(banner) = self.render_error_banner(cx) {
            main = main.child(banner);
        }
        if let Some(banner) = self.render_turn_banner() {
            main = main.child(banner);
        }
        main = main
            .child(self.render_stat_cards())
            .child(
                div()
                    .flex()
                    .gap(px(14.))
                    .flex_1()
                    .min_h(px(0.))
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_1()
                            .min_w(px(0.))
                            .gap(px(14.))
                            .child(self.render_quick_start(cx))
                            .child(self.render_transfer_card(cx)),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_none()
                            .w(px(396.))
                            .min_h(px(0.))
                            .gap(px(14.))
                            .child(self.render_room_card(window, cx))
                            .child(self.render_log_card()),
                    ),
            )
            .child(self.render_history_card(cx));
        main
    }

    fn render_error_banner(&self, cx: &mut Context<Self>) -> Option<Div> {
        let msg = self.error_banner.clone()?;
        Some(
            div()
                .flex()
                .flex_none()
                .items_center()
                .gap(px(10.))
                .px(px(14.))
                .py(px(9.))
                .rounded(px(10.))
                .bg(rgb(RED_BG))
                .border_1()
                .border_color(rgb(RED_BORDER))
                .child(icon_tile("!", RED, 0x3A1B1E, 22.0, 11.0, 12.0))
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .text_size(px(12.5))
                        .text_color(rgb(0xFECACA))
                        .child(msg),
                )
                .child(
                    div()
                        .id("dismiss-error")
                        .flex_none()
                        .px(px(8.))
                        .py(px(3.))
                        .rounded(px(5.))
                        .text_size(px(11.5))
                        .text_color(rgb(0xFCA5A5))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(0x3A1B1E)))
                        .child(t!("关闭", "Dismiss"))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.error_banner = None;
                            cx.notify();
                        })),
                ),
        )
    }

    /// Prominent TURN fallback banner. Appears as soon as the engine decides
    /// (or is forced) to use the relay and stays visible while the relay is in
    /// use, so the user can never miss that traffic is not peer-to-peer.
    fn render_turn_banner(&self) -> Option<Div> {
        if !(self.turn_ever_used && self.is_relay_active()) {
            return None;
        }
        let reason = self.relay_reason.unwrap_or(RelayReason::PeerFallback);
        let (title, detail, badge) = match &self.phase {
            ConnectionPhase::RelayRequested { .. } => (
                t!("正在启用 TURN 中继兜底", "Enabling TURN relay fallback"),
                tf!(
                    "{}。已向信令服务器申请中继会话，连接建立后文件流量将经中继转发。",
                    "{}. A relay session has been requested from the signaling server; file traffic will be relayed once connected.",
                    reason.label()
                ),
                t!("TURN · 申请中", "TURN · Requesting"),
            ),
            ConnectionPhase::RelayConnecting { relay_addr, .. } => (
                t!("正在启用 TURN 中继兜底", "Enabling TURN relay fallback"),
                tf!(
                    "{}。正在绑定中继服务器 {relay_addr}，稍候即可开始传输。",
                    "{}. Binding to relay server {relay_addr}; transfer will start shortly.",
                    reason.label()
                ),
                t!("TURN · 绑定中", "TURN · Binding"),
            ),
            ConnectionPhase::RelayConnected { relay_addr, .. } => (
                t!("已启用 TURN 中继兜底", "TURN relay fallback enabled"),
                tf!(
                    "{}。本次传输不经过 P2P 直连，文件流量经中继服务器 {relay_addr} 转发。",
                    "{}. This transfer does not use P2P direct; file traffic is relayed via {relay_addr}.",
                    reason.label()
                ),
                t!("TURN 中继", "TURN Relay"),
            ),
            _ => return None,
        };
        Some(
            div()
                .flex()
                .flex_none()
                .items_center()
                .gap(px(12.))
                .px(px(14.))
                .py(px(10.))
                .rounded(px(12.))
                .bg(rgb(AMBER_CARD))
                .border_1()
                .border_color(rgb(AMBER_BORDER))
                .child(icon_tile("⇄", AMBER_TEXT, AMBER_BG, 32.0, 9.0, 15.0))
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .flex()
                        .flex_col()
                        .gap(px(2.))
                        .child(
                            div()
                                .text_size(px(13.))
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(rgb(AMBER_TEXT))
                                .child(title),
                        )
                        .child(
                            div()
                                .text_size(px(11.5))
                                .text_color(rgb(0xD6B36A))
                                .child(detail),
                        ),
                )
                .child(pill(badge, 0x1A1205, AMBER)),
        )
    }

    fn render_stat_cards(&self) -> Div {
        // --- connection card
        let (conn_value, conn_sub, conn_col) = if !self.signaling_connected() {
            (
                t!("未连接", "Disconnected"),
                t!(
                    "信令服务器不可用，请点击右上角重新连接",
                    "Signaling server unavailable; click Reconnect in the top-right corner"
                )
                .to_string(),
                TEXT_2,
            )
        } else {
            match &self.phase {
                ConnectionPhase::DirectConnected { .. } | ConnectionPhase::RelayConnected { .. } => {
                    let path = self.phase_short();
                    let peer_name = self.peer().map(|p| p.name.clone()).unwrap_or_else(|| t!("对端", "Peer").into());
                    let sub = match self.path_mode() {
                        Some(PathMode::Relay) => tf!(
                            "房间 {} · 已通过 TURN 中继连接 {}",
                            "Room {} · connected via TURN relay to {}",
                            self.room_code().unwrap_or_default(),
                            peer_name
                        ),
                        _ => tf!(
                            "房间 {} · 已与 {} 建立直连",
                            "Room {} · direct connection to {}",
                            self.room_code().unwrap_or_default(),
                            peer_name
                        ),
                    };
                    (t!("已连接", "Connected"), sub, path.1)
                }
                ConnectionPhase::Punching => (
                    t!("打洞中", "Punching"),
                    tf!(
                        "正在与 {} 并发探测 {} 个候选地址",
                        "Probing with {} ({} candidate address(es))",
                        self.peer().map(|p| p.name.clone()).unwrap_or_else(|| t!("对端", "Peer").into()),
                        if self.is_relay_active() { 0 } else { 1 }
                    ),
                    BLUE,
                ),
                ConnectionPhase::RelayRequested { .. } | ConnectionPhase::RelayConnecting { .. } => (
                    t!("连接中", "Connecting"),
                    t!(
                        "UDP 打洞未成功，正在协商 TURN 中继链路",
                        "UDP punching failed; negotiating a TURN relay path"
                    )
                    .to_string(),
                    AMBER,
                ),
                ConnectionPhase::ExchangingCandidates => (
                    t!("连接中", "Connecting"),
                    t!(
                        "已匹配对端，正在交换候选地址与 NAT 信息",
                        "Peer matched; exchanging candidate addresses and NAT info"
                    )
                    .to_string(),
                    BLUE,
                ),
                ConnectionPhase::WaitingForPeer { .. } => (
                    t!("等待对端", "Waiting for peer"),
                    tf!(
                        "房间 {} 已就绪，等待对端输入房间码加入",
                        "Room {} is ready; waiting for the peer to enter the room code",
                        self.room_code().unwrap_or_default()
                    ),
                    ACCENT,
                ),
                ConnectionPhase::Idle => match &self.room {
                    RoomStatus::Joining { create, .. } => (
                        t!("加入中", "Joining"),
                        if *create {
                            t!("正在创建房间...", "Creating room...").into()
                        } else {
                            t!("正在加入房间...", "Joining room...").into()
                        },
                        BLUE,
                    ),
                    _ => (
                        t!("就绪", "Ready"),
                        t!(
                            "信令已连接，可发送文件或输入房间码加入",
                            "Signaling connected; send files or enter a room code to join"
                        )
                        .to_string(),
                        TEXT_2,
                    ),
                },
            }
        };

        // --- NAT card
        let (nat_value, nat_sub, nat_col) = match &self.nat_report {
            Some(r) => (
                i18n::nat_label(r.nat).to_string(),
                format!(
                    "{} · {} · {} ms",
                    i18n::mapping_label(r.mapping),
                    i18n::filtering_label(r.filtering),
                    r.elapsed_ms
                ),
                nat_color(r.nat),
            ),
            None => (
                t!("探测中", "Detecting").to_string(),
                t!(
                    "正在通过 STUN 式探测识别映射与过滤行为...",
                    "Detecting mapping and filtering behavior with STUN-style probes..."
                )
                .to_string(),
                TEXT_3,
            ),
        };

        // --- path card
        let (path_value, path_sub, path_col, relay_active) = match &self.phase {
            ConnectionPhase::DirectConnected { peer_addr, rtt_ms, .. } => (
                t!("P2P 直连", "P2P Direct").to_string(),
                tf!(
                    "对端 {}{}",
                    "Peer {}{}",
                    peer_addr,
                    rtt_ms.map(|r| format!(" · RTT {r} ms")).unwrap_or_default()
                ),
                GREEN,
                false,
            ),
            ConnectionPhase::RelayConnected { relay_addr, reason, .. } => (
                t!("TURN 中继", "TURN Relay").to_string(),
                tf!(
                    "经 {relay_addr} 转发 · {}",
                    "Relayed via {relay_addr} · {}",
                    reason.short()
                ),
                AMBER,
                true,
            ),
            ConnectionPhase::RelayRequested { reason } | ConnectionPhase::RelayConnecting { reason, .. } => (
                t!("TURN 协商中", "TURN Negotiating").to_string(),
                tf!(
                    "打洞未成功，{}，等待中继就绪",
                    "Punching failed; {}; waiting for the relay",
                    reason.short()
                ),
                AMBER,
                true,
            ),
            _ => (
                "—".to_string(),
                t!("尚未建立数据通道", "Data channel not established yet").to_string(),
                TEXT_3,
                false,
            ),
        };

        let conn_card = stat_card(
            "⇄",
            ACCENT,
            ACCENT_BG,
            t!("连接状态", "Connection"),
            conn_value.into(),
            TEXT,
            conn_sub,
            if conn_value == t!("已连接", "Connected") && conn_col == AMBER { AMBER } else { TEXT_3 },
            BG_CARD,
            BORDER,
        );
        let nat_card = stat_card(
            "N",
            nat_col,
            BG_CARD_ALT,
            t!("NAT 类型", "NAT Type"),
            nat_value,
            nat_col,
            nat_sub,
            TEXT_3,
            BG_CARD,
            BORDER,
        );
        let path_card = stat_card(
            "⇄",
            if relay_active { AMBER } else { GREEN },
            if relay_active { AMBER_BG } else { GREEN_BG },
            t!("传输路径", "Transfer Path"),
            path_value,
            path_col,
            path_sub,
            if relay_active { AMBER_TEXT } else { TEXT_3 },
            if relay_active { AMBER_CARD } else { BG_CARD },
            if relay_active { AMBER_BORDER } else { BORDER },
        );

        div()
            .flex()
            .flex_none()
            .gap(px(14.))
            .child(conn_card)
            .child(nat_card)
            .child(path_card)
    }

    fn render_quick_start(&self, cx: &mut Context<Self>) -> Div {
        let can_host = self.can_host();
        let can_join = self.can_join();
        let in_paired = self.in_paired_room();

        let mut host_row = div()
            .id("quick-host")
            .flex()
            .items_center()
            .gap(px(12.))
            .px(px(16.))
            .py(px(11.))
            .child(icon_tile("↑", if can_host { ACCENT } else { TEXT_3 }, ACCENT_BG, 34.0, 9.0, 15.0))
            .child(
                div()
                    .flex_1()
                    .min_w(px(0.))
                    .flex()
                    .flex_col()
                    .gap(px(2.))
                    .child(
                        div()
                            .text_size(px(13.5))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(if can_host { TEXT } else { TEXT_3 }))
                            .child(if in_paired {
                                t!("发送文件 · 当前房间", "Send Files · Current Room")
                            } else {
                                t!("发送文件 · 创建房间", "Send Files · Create Room")
                            }),
                    )
                    .child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_3))
                            .child(if in_paired {
                                t!(
                                    "选择本地文件（可多选），通过当前房间直接发送；双方可轮流发送",
                                    "Pick local files (multiple allowed) and send them over the current room; both sides can take turns"
                                )
                            } else {
                                t!(
                                    "选择本地文件（可多选），生成 6 位房间码并等待对端加入",
                                    "Pick local files (multiple allowed), get a 6-character room code, and wait for the peer to join"
                                )
                            }),
                    ),
            )
            .child(
                div()
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap(px(4.))
                    .text_size(px(11.5))
                    .text_color(rgb(if can_host { ACCENT } else { TEXT_3 }))
                    .child(t!("选择文件", "Choose Files"))
                    .child("→"),
            );
        if can_host {
            host_row = host_row
                .cursor_pointer()
                .hover(|s| s.bg(rgb(BG_HOVER)))
                .on_click(cx.listener(|this, _, _, cx| this.pick_and_host(cx)));
        }

        let mut join_row = div()
            .id("quick-join")
            .flex()
            .items_center()
            .gap(px(12.))
            .px(px(16.))
            .py(px(11.))
            .border_t_1()
            .border_color(rgb(BORDER_SOFT))
            .child(icon_tile("↓", if can_join { BLUE } else { TEXT_3 }, BLUE_BG, 34.0, 9.0, 15.0))
            .child(
                div()
                    .flex_1()
                    .min_w(px(0.))
                    .flex()
                    .flex_col()
                    .gap(px(2.))
                    .child(
                        div()
                            .text_size(px(13.5))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(if can_join { TEXT } else { TEXT_3 }))
                            .child(t!("接收文件 · 加入房间", "Receive Files · Join Room")),
                    )
                    .child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_3))
                            .child(t!(
                                "输入对端分享的房间码，自动协商路径并接收文件",
                                "Enter the room code shared by the peer; the path is negotiated automatically and files are received"
                            )),
                    ),
            )
            .child(
                div()
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap(px(4.))
                    .text_size(px(11.5))
                    .text_color(rgb(if can_join { BLUE } else { TEXT_3 }))
                    .child(t!("输入房间码", "Enter Room Code"))
                    .child("→"),
            );
        if can_join {
            join_row = join_row.cursor_pointer().hover(|s| s.bg(rgb(BG_HOVER))).on_click(
                cx.listener(|this, _, window, cx| {
                    window.focus(&this.room_focus, cx);
                    this.reset_caret_blink();
                    cx.notify();
                }),
            );
        }

        card()
            .flex_none()
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .px(px(16.))
                    .pt(px(12.))
                    .pb(px(8.))
                    .child(
                        div()
                            .text_size(px(14.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT))
                            .child(t!("快速开始", "Quick Start")),
                    )
                    .child(
                        div()
                            .text_size(px(11.))
                            .text_color(rgb(TEXT_3))
                            .child(if in_paired {
                                t!(
                                    "当前房间已连接，可继续发送文件，双方可互换收发",
                                    "Current room is connected; keep sending files — either side can send or receive"
                                )
                            } else if self.room_code().is_some() {
                                t!(
                                    "当前已有房间，离开后可再次使用",
                                    "A room is already active; leave it to start again"
                                )
                            } else {
                                t!(
                                    "任选一种方式开始端到端传输",
                                    "Choose either way to start an end-to-end transfer"
                                )
                            }),
                    ),
            )
            .child(host_row)
            .child(join_row)
    }

    fn render_transfer_card(&self, cx: &mut Context<Self>) -> Div {
        let mut c = card().flex_1().min_h(px(0.)).overflow_hidden();
        let state_badge = match &self.transfer {
            Some(t) => {
                let (fg, bg) = transfer_state_colors(t.state);
                pill(t.state.label(), fg, bg)
            }
            None => pill(t!("空闲", "Idle"), TEXT_3, BG_CARD_ALT),
        };
        c = c.child(
            div()
                .flex()
                .flex_none()
                .items_center()
                .justify_between()
                .px(px(16.))
                .pt(px(12.))
                .pb(px(8.))
                .child(
                    div()
                        .text_size(px(14.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(TEXT))
                        .child(t!("文件传输", "File Transfer")),
                )
                .child(state_badge),
        );

        let Some(t) = &self.transfer else {
            return c.child(
                div()
                    .flex()
                    .flex_1()
                    .flex_col()
                    .items_center()
                    .justify_center()
                    .gap(px(7.))
                    .px(px(20.))
                    .pb(px(16.))
                    .child(icon_tile("⇅", TEXT_3, BG_CARD_ALT, 42.0, 12.0, 19.0))
                    .child(
                        div()
                            .text_size(px(13.5))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT_2))
                            .child(t!("还没有传输任务", "No transfer task yet")),
                    )
                    .child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_3))
                            .child(t!(
                                "① 发送方选择文件创建房间  →  ② 接收方输入房间码  →  ③ 自动打洞并传输",
                                "① Sender picks files to create a room  →  ② Receiver enters the room code  →  ③ Automatic hole punching and transfer"
                            )),
                    ),
            );
        };

        let (state_fg, _) = transfer_state_colors(t.state);
        let fraction = t.fraction();
        let percent = (fraction * 100.0).round() as i32;
        let (dir_icon, dir_fg, dir_bg) = match t.direction {
            Direction::Send => ("↑", ACCENT, ACCENT_BG),
            Direction::Receive => ("↓", BLUE, BLUE_BG),
        };
        let path_str = t
            .path
            .map(|p| p.label())
            .unwrap_or(t!("尚未连接", "Not connected"));
        let batch_note = if t.batch_total > 1 {
            tf!(
                " · 第 {}/{} 个文件",
                " · file {}/{}",
                t.batch_index,
                t.batch_total
            )
        } else {
            String::new()
        };
        let subtitle = format!(
            "{} · {} · {}{}",
            t.direction.label(),
            format_bytes(t.total_bytes),
            path_str,
            batch_note
        );

        let bar_color = match t.state {
            TransferState::Completed => GREEN,
            TransferState::Failed => RED,
            TransferState::Verifying => PURPLE,
            TransferState::WaitingAccept => AMBER,
            TransferState::Rejected | TransferState::Canceled => TEXT_3,
            TransferState::Preparing | TransferState::WaitingForPeer => BLUE,
            TransferState::Sending => ACCENT,
            TransferState::Receiving => BLUE,
        };
        let fill_frac = if t.state.is_terminal() && t.state != TransferState::Completed {
            fraction
        } else {
            fraction
        };

        let right_stats = if matches!(t.state, TransferState::Sending | TransferState::Receiving) {
            let speed = format!("{} /s", format_bytes(t.speed_bps.max(0.0) as u64));
            match t.eta_secs {
                Some(secs) => tf!("{speed} · 剩余 {}", "{speed} · ETA {}", format_eta(secs)),
                None => speed,
            }
        } else {
            match t.state {
                TransferState::Preparing => {
                    t!("正在计算 BLAKE3 校验和", "Computing BLAKE3 checksum").to_string()
                }
                TransferState::WaitingForPeer => {
                    t!("等待对端与可用路径", "Waiting for peer and a usable path").to_string()
                }
                TransferState::WaitingAccept => {
                    if t.direction == Direction::Send {
                        t!("等待对方确认接收", "Waiting for the peer to accept").to_string()
                    } else {
                        t!("请选择接受或拒绝", "Please accept or reject").to_string()
                    }
                }
                TransferState::Verifying => t!("正在校验 BLAKE3", "Verifying BLAKE3").to_string(),
                TransferState::Completed => t!("传输完成", "Completed").to_string(),
                TransferState::Rejected => t!("对方未接收", "Rejected by peer").to_string(),
                TransferState::Failed => t!("传输失败", "Transfer failed").to_string(),
                TransferState::Canceled => t!("已取消", "Canceled").to_string(),
                _ => String::new(),
            }
        };

        let mut body = div()
            .flex()
            .flex_1()
            .min_h(px(0.))
            .flex_col()
            .gap(px(10.))
            .px(px(16.))
            .pb(px(13.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(11.))
                    .child(icon_tile(dir_icon, dir_fg, dir_bg, 36.0, 10.0, 16.0))
                    .child(
                        div()
                            .flex_1()
                            .min_w(px(0.))
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .child(
                                div()
                                    .text_size(px(14.5))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(rgb(TEXT))
                                    .truncate()
                                    .child(t.file_name.clone()),
                            )
                            .child(
                                div()
                                    .text_size(px(11.5))
                                    .text_color(rgb(TEXT_3))
                                    .truncate()
                                    .child(subtitle),
                            ),
                    )
                    .child(
                        div()
                            .flex_none()
                            .flex()
                            .flex_col()
                            .items_end()
                            .gap(px(1.))
                            .child(
                                div()
                                    .text_size(px(22.))
                                    .line_height(px(26.))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(rgb(TEXT))
                                    .child(format!("{percent}%")),
                            )
                            .child(
                                div()
                                    .text_size(px(10.5))
                                    .text_color(rgb(state_fg))
                                    .child(t.state.label()),
                            ),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .h(px(8.))
                    .rounded_full()
                    .bg(rgb(0x1D232A))
                    .overflow_hidden()
                    .child(
                        div()
                            .h_full()
                            .w(relative(fill_frac))
                            .rounded_full()
                            .bg(rgb(bar_color)),
                    ),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap(px(10.))
                    .child(
                        div()
                            .font_family(MONO_FONT)
                            .text_size(px(11.))
                            .text_color(rgb(TEXT_2))
                            .child(format!(
                                "{} / {}",
                                format_bytes(t.bytes_done),
                                format_bytes(t.total_bytes)
                            )),
                    )
                    .child(
                        div()
                            .flex_none()
                            .text_size(px(11.))
                            .text_color(rgb(state_fg))
                            .child(right_stats),
                    ),
            );

        // Contextual action buttons.
        let pending_offer = t.direction == Direction::Receive && t.state == TransferState::WaitingAccept;
        let active_transfer = t.state.is_active()
            && t.state != TransferState::WaitingAccept
            && t.state != TransferState::WaitingForPeer
            && t.state != TransferState::Preparing;
        let mut actions: Option<Div> = None;
        if pending_offer {
            let tid = t.transfer_id;
            let mut btns = div().flex().gap(px(8.)).child(
                div()
                    .id("accept-offer")
                    .px(px(14.))
                    .py(px(6.))
                    .rounded(px(7.))
                    .bg(rgb(ACCENT))
                    .text_color(rgb(0x05201D))
                    .text_size(px(12.))
                    .font_weight(FontWeight::SEMIBOLD)
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(0x5EEAD4)))
                    .child(t!("接受并接收", "Accept & Receive"))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.error_banner = None;
                        this.send(Command::AcceptOffer { transfer_id: tid });
                        cx.notify();
                    })),
            );
            if t.batch_total > 1 && t.batch_index < t.batch_total {
                btns = btns.child(
                    div()
                        .id("accept-rest")
                        .px(px(12.))
                        .py(px(6.))
                        .rounded(px(7.))
                        .bg(rgb(ACCENT_BG))
                        .border_1()
                        .border_color(rgb(ACCENT_BORDER))
                        .text_color(rgb(ACCENT_SOFT))
                        .text_size(px(12.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(0x15403D)))
                        .child(t!("全部接受", "Accept All"))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.error_banner = None;
                            this.send(Command::AcceptRest);
                            cx.notify();
                        })),
                );
            }
            btns = btns.child(
                div()
                    .id("reject-offer")
                    .px(px(14.))
                    .py(px(6.))
                    .rounded(px(7.))
                    .bg(rgb(BG_CARD_ALT))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .text_color(rgb(TEXT_2))
                    .text_size(px(12.))
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(RED_BG)).text_color(rgb(RED)).border_color(rgb(RED_BORDER)))
                    .child(t!("拒绝", "Reject"))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.send(Command::RejectOffer { transfer_id: tid });
                        cx.notify();
                    })),
            );
            actions = Some(btns);
        } else if active_transfer {
            actions = Some(
                div().flex().gap(px(8.)).child(
                    div()
                        .id("cancel-transfer")
                        .px(px(14.))
                        .py(px(6.))
                        .rounded(px(7.))
                        .bg(rgb(BG_CARD_ALT))
                        .border_1()
                        .border_color(rgb(BORDER))
                        .text_color(rgb(TEXT_2))
                        .text_size(px(12.))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(RED_BG)).text_color(rgb(RED)).border_color(rgb(RED_BORDER)))
                        .child(if t.direction == Direction::Send {
                            t!("取消发送", "Cancel Send")
                        } else {
                            t!("取消传输", "Cancel Transfer")
                        })
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.send(Command::CancelTransfer);
                            cx.notify();
                        })),
                ),
            );
        } else if t.state.is_terminal() && self.room_code().is_some() {
            actions = Some(
                div().flex().gap(px(8.)).child(
                    div()
                        .id("new-transfer")
                        .px(px(14.))
                        .py(px(6.))
                        .rounded(px(7.))
                        .bg(rgb(ACCENT_BG))
                        .border_1()
                        .border_color(rgb(ACCENT_BORDER))
                        .text_color(rgb(ACCENT_SOFT))
                        .text_size(px(12.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(0x15403D)))
                        .child(t!("继续发送文件", "Send More Files"))
                        .on_click(cx.listener(|this, _, _, cx| this.pick_and_host(cx))),
                ),
            );
        }
        let save_label = if t.state == TransferState::Completed {
            t!("已保存至", "Saved to")
        } else {
            t!("保存位置", "Save location")
        };
        match (actions, &t.saved_to) {
            // Completed / terminal with a saved file: message on its own line, then
            // path + "开始新传输" share a row so the card fits smaller windows.
            (Some(actions), Some(saved)) => {
                if let Some(msg) = &t.message {
                    body = body.child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .truncate()
                            .child(msg.clone()),
                    );
                }
                body = body.child(
                    div()
                        .flex()
                        .items_center()
                        .justify_between()
                        .gap(px(12.))
                        .child(
                            div()
                                .flex_1()
                                .min_w(px(0.))
                                .text_size(px(11.))
                                .text_color(rgb(ACCENT_SOFT))
                                .truncate()
                                .child(format!("{save_label} {}", saved.display())),
                        )
                        .child(actions),
                );
            }
            // Pending acceptance / active transfer: message and buttons share one row.
            (Some(actions), None) => {
                let mut footer = div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap(px(12.));
                if let Some(msg) = &t.message {
                    footer = footer.child(
                        div()
                            .flex_1()
                            .min_w(px(0.))
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .truncate()
                            .child(msg.clone()),
                    );
                } else {
                    footer = footer.child(div().flex_1());
                }
                body = body.child(footer.child(actions));
            }
            // No contextual action: plain message / saved-path lines.
            (None, saved) => {
                if let Some(msg) = &t.message {
                    body = body.child(
                        div()
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .truncate()
                            .child(msg.clone()),
                    );
                }
                if let Some(saved) = saved {
                    body = body.child(
                        div()
                            .text_size(px(11.))
                            .text_color(rgb(ACCENT_SOFT))
                            .truncate()
                            .child(format!("{save_label} {}", saved.display())),
                    );
                }
            }
        }

        c.child(body)
    }

    fn render_room_card(&self, window: &mut Window, cx: &mut Context<Self>) -> Div {
        let (badge_text, badge_fg, badge_bg) = match &self.room {
            RoomStatus::None => (t!("空闲", "Idle"), TEXT_2, BG_CARD_ALT),
            RoomStatus::Joining { .. } => (t!("连接中", "Connecting"), BLUE, BLUE_BG),
            RoomStatus::Waiting { .. } => (t!("等待对端", "Waiting for peer"), ACCENT, ACCENT_BG),
            RoomStatus::Paired { .. } => (t!("已配对", "Paired"), GREEN, GREEN_BG),
        };
        let mut c = card().flex_none().child(
            div()
                .flex()
                .flex_none()
                .items_center()
                .justify_between()
                .px(px(16.))
                .pt(px(12.))
                .pb(px(9.))
                .child(
                    div()
                        .text_size(px(14.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(TEXT))
                        .child(t!("房间与对端", "Room & Peer")),
                )
                .child(pill(badge_text, badge_fg, badge_bg)),
        );

        match &self.room {
            RoomStatus::None => {
                let focused = self.room_focus.is_focused(window);
                let can_join = self.can_join() && is_valid_room_code(self.room_field.text());
                c = c
                    .child(
                        div()
                            .px(px(16.))
                            .pb(px(6.))
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .child(t!(
                                "输入房间码，加入对端创建的房间",
                                "Enter the room code to join a room created by the peer"
                            )),
                    )
                    .child(
                        div()
                            .flex()
                            .gap(px(8.))
                            .px(px(16.))
                            .pb(px(12.))
                            .child(
                                div()
                                    .id("room-input")
                                    .flex_1()
                                    .min_w(px(0.))
                                    .h(px(38.))
                                    .flex()
                                    .items_center()
                                    .px(px(11.))
                                    .rounded(px(8.))
                                    .bg(rgb(BG_INPUT))
                                    .border_1()
                                    .border_color(rgb(if focused { ACCENT } else { BORDER }))
                                    .overflow_hidden()
                                    .track_focus(&self.room_focus)
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(|this, event: &MouseDownEvent, window, cx| {
                                            this.on_field_mouse_down(
                                                FieldKind::Room,
                                                event,
                                                window,
                                                cx,
                                            );
                                        }),
                                    )
                                    .on_mouse_move(cx.listener(
                                        |this, event: &MouseMoveEvent, window, cx| {
                                            this.on_pointer_move(event, window, cx);
                                        },
                                    ))
                                    .on_mouse_up(
                                        MouseButton::Left,
                                        cx.listener(|this, _: &MouseUpEvent, _, _| {
                                            this.end_drag_selection();
                                        }),
                                    )
                                    .on_mouse_up_out(
                                        MouseButton::Left,
                                        cx.listener(|this, _: &MouseUpEvent, _, _| {
                                            this.end_drag_selection();
                                        }),
                                    )
                                    .on_key_down(cx.listener(
                                        |this, event: &KeyDownEvent, window, cx| {
                                            this.on_field_key_down(
                                                FieldKind::Room,
                                                event,
                                                window,
                                                cx,
                                            );
                                        },
                                    ))
                                    .child(field_element(
                                        FieldPaint {
                                            kind: FieldKind::Room,
                                            focused,
                                            show_caret: focused && self.caret_visible,
                                            text: SharedString::from(
                                                self.room_field.text().to_string(),
                                            ),
                                            selection: self.room_field.selection(),
                                            cursor: self.room_field.cursor(),
                                        },
                                        self.room_geom.clone(),
                                    )),
                            )
                            .child({
                                let mut btn = div()
                                    .id("join-btn")
                                    .flex_none()
                                    .h(px(38.))
                                    .px(px(14.))
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .rounded(px(8.))
                                    .bg(rgb(if can_join { ACCENT } else { 0x123331 }))
                                    .text_color(rgb(if can_join { 0x05201D } else { 0x4B7B76 }))
                                    .text_size(px(12.5))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .child(t!("加入房间", "Join Room"));
                                if can_join {
                                    btn = btn
                                        .cursor_pointer()
                                        .hover(|s| s.bg(rgb(0x5EEAD4)))
                                        .on_click(cx.listener(|this, _, _, cx| this.perform_join(cx)));
                                }
                                btn
                            }),
                    )
                    .child(
                        div()
                            .mx(px(16.))
                            .mb(px(12.))
                            .px(px(11.))
                            .py(px(9.))
                            .rounded(px(8.))
                            .bg(rgb(BG_CARD_ALT))
                            .border_1()
                            .border_color(rgb(BORDER_SOFT))
                            .flex()
                            .flex_col()
                            .gap(px(4.))
                            .child(hint_line(
                                "1",
                                t!(
                                    "发送方选择文件创建房间，把房间码告诉对端",
                                    "The sender picks files to create a room and shares the room code with the peer"
                                ),
                            ))
                            .child(hint_line(
                                "2",
                                t!(
                                    "接收方输入房间码并点击「加入房间」",
                                    "The receiver enters the room code and clicks “Join Room”"
                                ),
                            ))
                            .child(hint_line(
                                "3",
                                t!(
                                    "自动交换候选地址，优先直连，必要时启用 TURN 中继",
                                    "Candidates are exchanged automatically: direct connection first, TURN relay when needed"
                                ),
                            )),
                    );
            }
            RoomStatus::Joining { room, create } => {
                c = c
                    .child(
                        div()
                            .px(px(16.))
                            .pb(px(6.))
                            .text_size(px(11.5))
                            .text_color(rgb(TEXT_2))
                            .child(if *create {
                                t!("正在创建房间...", "Creating room...")
                            } else {
                                t!("正在加入房间...", "Joining room...")
                            }),
                    )
                    .child(code_boxes(room, true));
            }
            RoomStatus::Waiting { room } => {
                c = c
                    .child(
                        div()
                            .px(px(16.))
                            .pb(px(7.))
                            .flex()
                            .items_center()
                            .justify_between()
                            .child(
                                div()
                                    .text_size(px(11.5))
                                    .text_color(rgb(TEXT_2))
                                    .child(t!("房间码 · 分享给对端节点", "Room Code · Share with the peer")),
                            )
                            .child(
                                div()
                                    .id("copy-room")
                                    .px(px(8.))
                                    .py(px(3.))
                                    .rounded(px(5.))
                                    .bg(rgb(ACCENT_BG))
                                    .border_1()
                                    .border_color(rgb(ACCENT_BORDER))
                                    .text_size(px(11.))
                                    .text_color(rgb(ACCENT_SOFT))
                                    .cursor_pointer()
                                    .hover(|s| s.bg(rgb(0x15403D)))
                                    .child(t!("复制房间码", "Copy Room Code"))
                                    .on_click(cx.listener({
                                        let code = room.clone();
                                        move |this, _, _, cx| {
                                            this.copy_text(
                                                code.clone(),
                                                t!("房间码已复制", "Room code copied"),
                                                cx,
                                            );
                                        }
                                    })),
                            ),
                    )
                    .child(code_boxes(room, false))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(7.))
                            .px(px(16.))
                            .pt(px(10.))
                            .pb(px(4.))
                            .child(dot(ACCENT, 6.0))
                            .child(
                                div()
                                    .text_size(px(11.5))
                                    .text_color(rgb(TEXT_2))
                                    .child(t!(
                                        "等待对端输入房间码加入...",
                                        "Waiting for the peer to enter the room code..."
                                    )),
                            ),
                    );
            }
            RoomStatus::Paired { room, role, peer } => {
                let (path_txt, path_fg, path_bg) = match self.path_mode() {
                    Some(PathMode::Direct) => (t!("P2P 直连", "P2P Direct"), GREEN, GREEN_BG),
                    Some(PathMode::Relay) => (t!("TURN 中继", "TURN Relay"), AMBER_TEXT, AMBER_BG),
                    None => {
                        let (txt, col) = self.phase_short();
                        (txt, col, BG_CARD_ALT)
                    }
                };
                let (phase_txt, phase_col) = self.phase_short();
                let first_char = peer
                    .name
                    .chars()
                    .next()
                    .map(|ch| ch.to_string())
                    .unwrap_or_else(|| t!("对", "P").to_string());
                let code_row = div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .px(px(16.))
                    .pb(px(8.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(
                                div()
                                    .text_size(px(11.5))
                                    .text_color(rgb(TEXT_3))
                                    .child(t!("房间码", "Room Code")),
                            )
                            .child(
                                div()
                                    .font_family(MONO_FONT)
                                    .text_size(px(19.))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(rgb(ACCENT))
                                    .child(room.clone()),
                            )
                            .child(pill(
                                if *role == RoomRole::Host {
                                    t!("房主", "Host")
                                } else {
                                    t!("访客", "Guest")
                                },
                                ACCENT_SOFT,
                                ACCENT_BG,
                            )),
                    )
                    .child(
                        div()
                            .id("copy-room-paired")
                            .px(px(8.))
                            .py(px(3.))
                            .rounded(px(5.))
                            .bg(rgb(BG_CARD_ALT))
                            .border_1()
                            .border_color(rgb(BORDER))
                            .text_size(px(11.))
                            .text_color(rgb(TEXT_2))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BG_HOVER)).text_color(rgb(ACCENT_SOFT)))
                            .child(t!("复制", "Copy"))
                            .on_click(cx.listener({
                                let code = room.clone();
                                move |this, _, _, cx| {
                                    this.copy_text(
                                        code.clone(),
                                        t!("房间码已复制", "Room code copied"),
                                        cx,
                                    );
                                }
                            })),
                    );
                c = c.child(code_row).child(
                    div()
                        .mx(px(16.))
                        .mb(px(10.))
                        .p(px(11.))
                        .rounded(px(9.))
                        .bg(rgb(BG_CARD_ALT))
                        .border_1()
                        .border_color(rgb(BORDER_SOFT))
                        .flex()
                        .flex_col()
                        .gap(px(8.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(10.))
                                .child(
                                    div()
                                        .flex_none()
                                        .flex()
                                        .items_center()
                                        .justify_center()
                                        .w(px(36.))
                                        .h(px(36.))
                                        .rounded(px(10.))
                                        .bg(rgb(BLUE_BG))
                                        .border_1()
                                        .border_color(rgb(BLUE_BORDER))
                                        .text_color(rgb(BLUE))
                                        .text_size(px(14.))
                                        .font_weight(FontWeight::SEMIBOLD)
                                        .child(first_char),
                                )
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w(px(0.))
                                        .flex()
                                        .flex_col()
                                        .gap(px(2.))
                                        .child(
                                            div()
                                                .text_size(px(13.))
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .text_color(rgb(TEXT))
                                                .truncate()
                                                .child(peer.name.clone()),
                                        )
                                        .child(
                                            div()
                                                .text_size(px(11.))
                                                .text_color(rgb(TEXT_3))
                                                .truncate()
                                                .child(format!(
                                                    "{} · {}",
                                                    i18n::nat_label(peer.nat),
                                                    peer.nat.label_en()
                                                )),
                                        ),
                                )
                                .child(pill(path_txt, path_fg, path_bg)),
                        )
                        .child(
                            div()
                                .flex()
                                .flex_col()
                                .gap(px(1.))
                                .child(key_value_row(
                                    t!("对端映射", "Peer Mapping"),
                                    peer.public_addr
                                        .map(|a| a.to_string())
                                        .unwrap_or_else(|| t!("未知", "Unknown").into()),
                                    TEXT_2,
                                    true,
                                ))
                                .child(key_value_row(
                                    t!("本端映射", "Local Mapping"),
                                    self.nat_report
                                        .as_ref()
                                        .map(|r| r.public_addr.to_string())
                                        .unwrap_or_else(|| "—".into()),
                                    TEXT_2,
                                    true,
                                ))
                                .child(key_value_row(
                                    t!("连接阶段", "Connection Phase"),
                                    phase_txt.to_string(),
                                    phase_col,
                                    false,
                                )),
                        ),
                );
            }
        }

        // Download directory row (always visible).
        c = c.child(
            div()
                .flex()
                .items_center()
                .gap(px(8.))
                .mx(px(16.))
                .mt(px(2.))
                .mb(px(10.))
                .px(px(10.))
                .py(px(7.))
                .rounded(px(8.))
                .bg(rgb(BG_CARD_ALT))
                .border_1()
                .border_color(rgb(BORDER_SOFT))
                .child(icon_tile("↓", BLUE, BLUE_BG, 22.0, 6.0, 11.0))
                .child(
                    div()
                        .flex_1()
                        .min_w(px(0.))
                        .flex()
                        .flex_col()
                        .gap(px(1.))
                        .child(
                            div()
                                .text_size(px(10.5))
                                .text_color(rgb(TEXT_3))
                                .child(t!("接收文件保存目录", "Download Directory")),
                        )
                        .child(
                            div()
                                .text_size(px(11.5))
                                .text_color(rgb(TEXT_2))
                                .truncate()
                                .child(self.download_dir.display().to_string()),
                        ),
                )
                .child(
                    div()
                        .id("change-dir")
                        .flex_none()
                        .px(px(8.))
                        .py(px(4.))
                        .rounded(px(5.))
                        .text_size(px(11.5))
                        .text_color(rgb(ACCENT))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(ACCENT_BG)))
                        .child(t!("更改", "Change"))
                        .on_click(cx.listener(|this, _, _, cx| this.pick_download_dir(cx))),
                ),
        );

        if self.room_code().is_some() {
            c = c.child(
                div()
                    .id("leave-room")
                    .mx(px(16.))
                    .mb(px(13.))
                    .h(px(34.))
                    .flex()
                    .items_center()
                    .justify_center()
                    .rounded(px(8.))
                    .bg(rgb(BG_CARD_ALT))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .text_size(px(12.))
                    .text_color(rgb(TEXT_2))
                    .cursor_pointer()
                    .hover(|s| {
                        s.bg(rgb(RED_BG))
                            .text_color(rgb(RED))
                            .border_color(rgb(RED_BORDER))
                    })
                    .child(t!("离开房间", "Leave Room"))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.send(Command::Leave);
                        cx.notify();
                    })),
            );
        }
        c
    }

    fn render_log_card(&self) -> Div {
        let c = card().flex_1().min_h(px(0.)).overflow_hidden().child(
            div()
                .flex()
                .flex_none()
                .items_center()
                .justify_between()
                .px(px(16.))
                .pt(px(12.))
                .pb(px(6.))
                .child(
                    div()
                        .text_size(px(14.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(TEXT))
                        .child(t!("活动日志", "Activity Log")),
                )
                .child(pill(
                    tf!("{} 条", "{} entries", self.logs.len()),
                    TEXT_2,
                    BG_CARD_ALT,
                )),
        );
        let mut list = div()
            .id("activity-log")
            .flex()
            .flex_1()
            .min_h(px(0.))
            .flex_col()
            .overflow_y_scroll()
            .px(px(14.))
            .pb(px(8.));
        if self.logs.is_empty() {
            list = list.child(
                div()
                    .py(px(14.))
                    .text_size(px(11.5))
                    .text_color(rgb(TEXT_3))
                    .child(t!(
                        "暂无日志 · 节点连接、NAT 探测与打洞过程会记录在这里",
                        "No logs yet · node connection, NAT detection, and hole punching will be recorded here"
                    )),
            );
        } else {
            for entry in self.logs.iter().rev().take(60) {
                let color = match entry.level {
                    LogLevel::Info => TEXT_2,
                    LogLevel::Success => GREEN,
                    LogLevel::Warn => AMBER,
                    LogLevel::Error => RED,
                };
                let text_color = match entry.level {
                    LogLevel::Info => TEXT_2,
                    other => level_color(other),
                };
                list = list.child(
                    div()
                        .flex()
                        .flex_none()
                        .items_start()
                        .gap(px(8.))
                        .py(px(5.))
                        .border_b_1()
                        .border_color(rgb(BORDER_SOFT))
                        .child(
                            div()
                                .flex_none()
                                .w(px(50.))
                                .font_family(MONO_FONT)
                                .text_size(px(10.))
                                .text_color(rgb(TEXT_3))
                                .child(entry.time.clone()),
                        )
                        .child(div().flex_none().mt(px(4.)).child(dot(color, 5.0)))
                        .child(
                            div()
                                .flex_1()
                                .min_w(px(0.))
                                .text_size(px(11.5))
                                .text_color(rgb(text_color))
                                .child(entry.message.clone()),
                        ),
                );
            }
        }
        c.child(list)
    }

    fn render_history_card(&self, cx: &mut Context<Self>) -> Div {
        let mut header = div()
            .flex()
            .flex_none()
            .items_center()
            .justify_between()
            .px(px(16.))
            .pt(px(11.))
            .pb(px(7.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(
                        div()
                            .text_size(px(14.))
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(rgb(TEXT))
                            .child(t!("传输记录", "Transfer History")),
                    )
                    .child(pill(format!("{}", self.history.len()), TEXT_2, BG_CARD_ALT)),
            );
        if !self.history.is_empty() {
            header = header.child(
                div()
                    .id("clear-history")
                    .px(px(8.))
                    .py(px(3.))
                    .rounded(px(5.))
                    .text_size(px(11.))
                    .text_color(rgb(TEXT_3))
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(BG_HOVER)).text_color(rgb(RED)))
                    .child(t!("清空记录", "Clear History"))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.history.clear();
                        cx.notify();
                    })),
            );
        }

        let c = card().flex_none().child(header);
        if self.history.is_empty() {
            return c.child(
                div()
                    .px(px(16.))
                    .pt(px(5.))
                    .pb(px(15.))
                    .text_size(px(12.))
                    .text_color(rgb(TEXT_3))
                    .child(t!(
                        "暂无传输记录 · 完成、拒绝、取消或失败的传输会归档在这里",
                        "No transfer history yet · completed, rejected, canceled, or failed transfers will appear here"
                    )),
            );
        }
        let mut row = div().flex().gap(px(10.)).px(px(14.)).pb(px(12.));
        for item in self.history.iter().take(3) {
            let rec = &item.record;
            let (icon, icon_fg, icon_bg) = match (rec.direction, rec.state) {
                (_, TransferState::Completed) => ("✓", GREEN, GREEN_BG),
                (_, TransferState::Failed) => ("!", RED, RED_BG),
                (_, TransferState::Rejected) => ("×", TEXT_2, BG_CARD_ALT),
                (_, TransferState::Canceled) => ("–", TEXT_2, BG_CARD_ALT),
                (Direction::Send, _) => ("↑", ACCENT, ACCENT_BG),
                (Direction::Receive, _) => ("↓", BLUE, BLUE_BG),
            };
            let path_txt = rec
                .path
                .map(|p| p.label())
                .unwrap_or("—");
            let sub = format!(
                "{} · {} · {} · {}",
                rec.direction.label(),
                format_bytes(rec.total_bytes),
                path_txt,
                rec.state.label()
            );
            let state_fg = match rec.state {
                TransferState::Completed => GREEN,
                TransferState::Failed => RED,
                TransferState::Rejected | TransferState::Canceled => TEXT_2,
                _ => ACCENT,
            };
            let mut state_pill = pill(rec.state.label().to_string(), state_fg, BG_CARD);
            if rec.state != TransferState::Completed && rec.state != TransferState::Failed {
                // keep neutral colors for non-decisive states
                state_pill = pill(rec.state.label().to_string(), TEXT_2, BG_CARD);
            }
            row = row.child(
                div()
                    .flex()
                    .flex_1()
                    .min_w(px(0.))
                    .items_center()
                    .gap(px(10.))
                    .px(px(11.))
                    .py(px(8.))
                    .rounded(px(9.))
                    .bg(rgb(BG_CARD_ALT))
                    .border_1()
                    .border_color(rgb(BORDER_SOFT))
                    .child(icon_tile(icon, icon_fg, icon_bg, 28.0, 8.0, 12.0))
                    .child(
                        div()
                            .flex_1()
                            .min_w(px(0.))
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .child(
                                div()
                                    .text_size(px(12.5))
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(rgb(TEXT))
                                    .truncate()
                                    .child(rec.file_name.clone()),
                            )
                            .child(
                                div()
                                    .text_size(px(10.5))
                                    .text_color(rgb(TEXT_3))
                                    .truncate()
                                    .child(sub),
                            ),
                    )
                    .child(
                        div()
                            .flex_none()
                            .flex()
                            .flex_col()
                            .items_end()
                            .gap(px(4.))
                            .child(
                                div()
                                    .font_family(MONO_FONT)
                                    .text_size(px(10.))
                                    .text_color(rgb(TEXT_3))
                                    .child(item.time.clone()),
                            )
                            .child(state_pill),
                    ),
            );
        }
        c.child(row)
    }
}

impl Render for AppView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let room_focused = self.room_focus.is_focused(window);
        let server_focused = self.server_modal_open && self.server_focus.is_focused(window);
        self.editing_active = room_focused || server_focused;

        let mut root = div()
            .id("app-root")
            .relative()
            .flex()
            .flex_col()
            .size_full()
            .bg(rgb(BG_APP))
            .text_color(rgb(TEXT))
            .font_family(UI_FONT)
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, window, cx| {
                this.on_pointer_move(event, window, cx);
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _: &MouseUpEvent, _, _| {
                    this.end_drag_selection();
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(|this, _: &MouseUpEvent, _, _| {
                    this.end_drag_selection();
                }),
            )
            .child(self.render_top_bar(cx))
            .child(
                div()
                    .flex()
                    .flex_1()
                    .min_h(px(0.))
                    .child(self.render_sidebar(cx))
                    .child(self.render_main(window, cx)),
            )
            .child(self.render_status_bar());
        if self.server_modal_open {
            root = root.child(self.render_server_modal(window, cx));
        }
        root
    }
}

// ===========================================================================
// Small presentational helpers
// ===========================================================================

fn chip_with_dot(text: impl Into<SharedString>, color: u32) -> Div {
    div()
        .flex()
        .items_center()
        .gap(px(6.))
        .px(px(10.))
        .py(px(5.))
        .rounded(px(7.))
        .bg(rgb(BG_CARD))
        .border_1()
        .border_color(rgb(BORDER))
        .child(dot(color, 6.0))
        .child(
            div()
                .text_size(px(11.5))
                .text_color(rgb(TEXT_2))
                .child(text.into()),
        )
}

fn group_header(chevron: &'static str, title: &'static str) -> Div {
    div()
        .flex()
        .items_center()
        .gap(px(6.))
        .px(px(16.))
        .pt(px(10.))
        .pb(px(4.))
        .child(
            div()
                .text_size(px(10.))
                .text_color(rgb(TEXT_3))
                .child(chevron),
        )
        .child(
            div()
                .text_size(px(11.5))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(TEXT_2))
                .child(title),
        )
}

#[allow(clippy::too_many_arguments)]
fn stat_card(
    glyph: &'static str,
    glyph_fg: u32,
    glyph_bg: u32,
    label: &'static str,
    value: String,
    value_color: u32,
    sub: String,
    sub_color: u32,
    card_bg: u32,
    border: u32,
) -> Div {
    div()
        .flex()
        .flex_1()
        .min_w(px(0.))
        .h(px(96.))
        .flex_col()
        .justify_between()
        .px(px(15.))
        .py(px(12.))
        .rounded(px(12.))
        .bg(rgb(card_bg))
        .border_1()
        .border_color(rgb(border))
        .child(
            div()
                .flex()
                .items_center()
                .gap(px(8.))
                .child(icon_tile(glyph, glyph_fg, glyph_bg, 22.0, 6.0, 11.0))
                .child(
                    div()
                        .text_size(px(12.))
                        .text_color(rgb(TEXT_2))
                        .child(label),
                ),
        )
        .child(
            div()
                .flex()
                .flex_col()
                .gap(px(1.))
                .child(
                    div()
                        .text_size(px(23.))
                        .line_height(px(28.))
                        .font_weight(FontWeight::SEMIBOLD)
                        .text_color(rgb(value_color))
                        .truncate()
                        .child(value),
                )
                .child(
                    div()
                        .text_size(px(11.))
                        .text_color(rgb(sub_color))
                        .truncate()
                        .child(sub),
                ),
        )
}

fn code_boxes(code: &str, dim: bool) -> Div {
    let mut row = div().flex().gap(px(7.)).px(px(16.)).pb(px(8.));
    for ch in code.chars() {
        row = row.child(
            div()
                .flex()
                .items_center()
                .justify_center()
                .w(px(38.))
                .h(px(46.))
                .rounded(px(8.))
                .bg(rgb(BG_INPUT))
                .border_1()
                .border_color(rgb(if dim { BORDER_SOFT } else { ACCENT_BORDER }))
                .font_family(MONO_FONT)
                .text_size(px(22.))
                .font_weight(FontWeight::BOLD)
                .text_color(rgb(if dim { TEXT_3 } else { ACCENT }))
                .child(ch.to_string()),
        );
    }
    row
}

fn hint_line(index: &'static str, text: &'static str) -> Div {
    div()
        .flex()
        .items_start()
        .gap(px(7.))
        .child(
            div()
                .flex_none()
                .flex()
                .items_center()
                .justify_center()
                .w(px(16.))
                .h(px(16.))
                .rounded_full()
                .bg(rgb(ACCENT_BG))
                .text_size(px(9.5))
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(rgb(ACCENT_SOFT))
                .child(index),
        )
        .child(
            div()
                .flex_1()
                .text_size(px(11.))
                .line_height(px(16.))
                .text_color(rgb(TEXT_3))
                .child(text),
        )
}

fn nat_color(nat: NatType) -> u32 {
    match nat {
        NatType::FullCone => GREEN,
        NatType::RestrictedCone => BLUE,
        NatType::PortRestrictedCone => PURPLE,
        NatType::Symmetric => AMBER,
        NatType::Unknown => TEXT_3,
    }
}

fn transfer_state_colors(state: TransferState) -> (u32, u32) {
    match state {
        TransferState::Preparing | TransferState::WaitingForPeer => (BLUE, BLUE_BG),
        TransferState::WaitingAccept => (AMBER_TEXT, AMBER_BG),
        TransferState::Sending => (ACCENT_SOFT, ACCENT_BG),
        TransferState::Receiving => (BLUE, BLUE_BG),
        TransferState::Verifying => (PURPLE, PURPLE_BG),
        TransferState::Completed => (GREEN, GREEN_BG),
        TransferState::Rejected => (TEXT_2, BG_CARD_ALT),
        TransferState::Failed => (RED, RED_BG),
        TransferState::Canceled => (TEXT_2, BG_CARD_ALT),
    }
}

fn level_color(level: LogLevel) -> u32 {
    match level {
        LogLevel::Info => TEXT_2,
        LogLevel::Success => 0x86EFAC,
        LogLevel::Warn => AMBER_TEXT,
        LogLevel::Error => 0xFCA5A5,
    }
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn format_eta(secs: u64) -> String {
    if secs >= 3600 {
        format!("{:02}:{:02}:{:02}", secs / 3600, (secs % 3600) / 60, secs % 60)
    } else {
        format!("{:02}:{:02}", secs / 60, secs % 60)
    }
}
