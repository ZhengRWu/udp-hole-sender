//! Ratatui rendering for the TUI client: a dark dashboard with a header,
//! stat cards, room + transfer panels, history + log panels, footer hints and
//! modal dialogs.

use punch_core::i18n::{filtering_label, mapping_label, nat_label};
use punch_core::{ConnectionPhase, Direction, RelayReason, RoomStatus, SignalingState, TransferState, t, tf};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Wrap};

use crate::app::{
    Modal, ModalKind, TuiApp, format_eta, format_size, level_color, nat_color, room_role_label,
    transfer_state_colors,
};

// Palette mirrors the GPUI client (crates/client/src/theme.rs).
pub const BG_APP: u32 = 0x0B0D10;
pub const BG_CARD: u32 = 0x111419;
pub const BG_CARD_ALT: u32 = 0x0E1115;
pub const BG_INPUT: u32 = 0x0A0D10;
pub const BORDER: u32 = 0x232930;
pub const TEXT: u32 = 0xE8EEF4;
pub const TEXT_2: u32 = 0x9AA6B2;
pub const TEXT_3: u32 = 0x687482;

pub const ACCENT: u32 = 0x2DD4BF;
pub const ACCENT_SOFT: u32 = 0x99F6E4;
pub const ACCENT_BG: u32 = 0x0F2E2D;
pub const ACCENT_BORDER: u32 = 0x1E5A56;

pub const GREEN: u32 = 0x3DDC97;
pub const GREEN_BG: u32 = 0x0F2A21;

pub const BLUE: u32 = 0x60A5FA;
pub const BLUE_BG: u32 = 0x121F33;

pub const AMBER: u32 = 0xF5B638;
pub const AMBER_TEXT: u32 = 0xFCD34D;
pub const AMBER_BG: u32 = 0x2A1E0B;
pub const AMBER_CARD: u32 = 0x18130B;
pub const AMBER_BORDER: u32 = 0x6B4E18;

pub const RED: u32 = 0xF87171;
pub const RED_BG: u32 = 0x2A1417;
pub const RED_BORDER: u32 = 0x5C2A2F;

pub const PURPLE: u32 = 0xA78BFA;
pub const PURPLE_BG: u32 = 0x1D1830;

const MIN_WIDTH: u16 = 80;
const MIN_HEIGHT: u16 = 22;

pub fn color(v: u32) -> Color {
    Color::Rgb((v >> 16) as u8, ((v >> 8) & 0xff) as u8, (v & 0xff) as u8)
}

fn fg(v: u32) -> Style {
    Style::default().fg(color(v))
}

fn bold(v: u32) -> Style {
    Style::default().fg(color(v)).add_modifier(Modifier::BOLD)
}

fn chip(text: &str, fg_color: u32, bg_color: u32) -> Span<'static> {
    Span::styled(
        format!(" {text} "),
        Style::default()
            .fg(color(fg_color))
            .bg(color(bg_color))
            .add_modifier(Modifier::BOLD),
    )
}

/// Clip a string to `width` display columns, appending an ellipsis when cut.
fn fit(s: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    if s.chars().count() <= width {
        return s.to_string();
    }
    let mut out: String = s.chars().take(width.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn card_block(title: &str, border: u32) -> Block<'static> {
    Block::bordered()
        .border_style(fg(border))
        .style(Style::default().bg(color(BG_CARD)).fg(color(TEXT)))
        .title(Line::from(Span::styled(
            format!(" {title} "),
            bold(TEXT_2),
        )))
}

pub fn draw(frame: &mut Frame, app: &TuiApp) {
    let area = frame.area();
    frame.render_widget(
        Block::default().style(Style::default().bg(color(BG_APP)).fg(color(TEXT))),
        area,
    );

    if area.width < MIN_WIDTH || area.height < MIN_HEIGHT {
        let msg = vec![
            Line::from(Span::styled(t!("UDP 打洞文件传输", "UDP Hole-Punch File Transfer"), bold(ACCENT))),
            Line::from(""),
            Line::from(Span::styled(
                tf!(
                    "终端窗口过小（当前 {}×{}，至少需要 {}×{}）",
                    "Terminal too small (current {}×{}, minimum {}×{} required)",
                    area.width,
                    area.height,
                    MIN_WIDTH,
                    MIN_HEIGHT
                ),
                fg(AMBER_TEXT),
            )),
            Line::from(Span::styled(
                t!(
                    "请放大终端窗口，或按 q 退出",
                    "Enlarge the terminal window, or press q to quit"
                ),
                fg(TEXT_3),
            )),
        ];
        frame.render_widget(
            Paragraph::new(msg).wrap(Wrap { trim: true }),
            Rect {
                x: area.x + 1,
                y: area.y + 1,
                width: area.width.saturating_sub(2),
                height: area.height.saturating_sub(2),
            },
        );
        return;
    }

    let banner_h = if app.turn_banner_active() { 4 } else { 0 };
    let error_h = if app.error_banner.is_some() { 3 } else { 0 };
    let chunks = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(banner_h),
        Constraint::Length(error_h),
        Constraint::Length(5),
        Constraint::Min(12),
        Constraint::Length(1),
    ])
    .split(area);

    draw_header(frame, chunks[0], app);
    if banner_h > 0 {
        draw_turn_banner(frame, chunks[1], app);
    }
    if error_h > 0 {
        draw_error_banner(frame, chunks[2], app);
    }
    draw_stats(frame, chunks[3], app);

    let body = Layout::horizontal([Constraint::Percentage(56), Constraint::Percentage(44)])
        .split(chunks[4]);
    let left = Layout::vertical([Constraint::Length(9), Constraint::Min(8)]).split(body[0]);
    let right = Layout::vertical([Constraint::Length(9), Constraint::Min(6)]).split(body[1]);
    draw_room_card(frame, left[0], app);
    draw_transfer_card(frame, left[1], app);
    draw_history_card(frame, right[0], app);
    draw_logs_card(frame, right[1], app);
    draw_footer(frame, chunks[5], app);

    if let Some(modal) = &app.modal {
        draw_modal(frame, area, modal);
    }
}

// ---------------------------------------------------------------------------
// Header
// ---------------------------------------------------------------------------

fn draw_header(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let mut right_spans: Vec<Span<'static>> = Vec::new();
    let sig = match &app.signaling {
        SignalingState::Connected { .. } => chip(t!("信令 已连接", "Signal · Online"), 0x0B1A14, GREEN),
        SignalingState::Connecting => chip(t!("信令 连接中", "Signal · Connecting"), BLUE_BG, BLUE),
        SignalingState::Disconnected { .. } => chip(t!("信令 已断开", "Signal · Offline"), RED_BG, RED),
    };
    right_spans.push(sig);
    right_spans.push(Span::raw(" "));
    match app.path_mode() {
        Some(punch_core::PathMode::Direct) => {
            right_spans.push(chip(t!("P2P 直连", "P2P Direct"), GREEN_BG, GREEN))
        }
        Some(punch_core::PathMode::Relay) => {
            right_spans.push(chip(t!("TURN 中继", "TURN Relay"), AMBER_BG, AMBER_TEXT))
        }
        None => right_spans.push(chip(t!("未连接", "Disconnected"), BG_CARD, TEXT_3)),
    }
    if app.turn_banner_active() {
        right_spans.push(Span::raw(" "));
        right_spans.push(chip(t!("TURN 中继兜底", "TURN Fallback"), AMBER_BG, AMBER_TEXT));
    }
    let right_w: usize = right_spans.iter().map(|s| s.width()).sum();
    let right_w = (right_w as u16 + 1).min(area.width / 2);
    let cols = Layout::horizontal([Constraint::Min(10), Constraint::Length(right_w)]).split(area);

    let left = Line::from(vec![
        Span::styled(format!(" {} ", t!("UDP 打洞文件传输", "UDP Hole-Punch File Transfer")), bold(ACCENT)),
        Span::styled(format!("· {}", app.name), fg(TEXT)),
        Span::styled(format!("  {}", app.server_url), fg(TEXT_3)),
    ]);
    frame.render_widget(Paragraph::new(left), cols[0]);
    frame.render_widget(
        Paragraph::new(Line::from(right_spans)).style(Style::default().bg(color(BG_APP))),
        cols[1],
    );
}

// ---------------------------------------------------------------------------
// Banners
// ---------------------------------------------------------------------------

fn draw_turn_banner(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let reason = app.relay_reason.unwrap_or(RelayReason::PeerFallback);
    let (title, detail, badge) = match &app.phase {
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
        _ => (
            t!("TURN 中继兜底", "TURN relay fallback"),
            reason.label().to_string(),
            t!("TURN 中继", "TURN Relay"),
        ),
    };
    let lines = vec![
        Line::from(vec![
            Span::styled(format!(" ⚠ {title}"), bold(AMBER_TEXT)),
            Span::raw("  "),
            chip(badge, 0x1A1205, AMBER),
        ]),
        Line::from(Span::styled(format!("   {detail}"), fg(0xD6B36A))),
    ];
    let block = Block::bordered()
        .border_style(fg(AMBER_BORDER))
        .style(Style::default().bg(color(AMBER_CARD)).fg(color(AMBER_TEXT)));
    frame.render_widget(Paragraph::new(lines).block(block), area);
}

fn draw_error_banner(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let Some(err) = &app.error_banner else {
        return;
    };
    let line = Line::from(Span::styled(format!(" ✗ {err}"), bold(0xFCA5A5)));
    let block = Block::bordered()
        .border_style(fg(RED_BORDER))
        .style(Style::default().bg(color(RED_BG)).fg(color(0xFCA5A5)));
    frame.render_widget(Paragraph::new(line).block(block), area);
}

// ---------------------------------------------------------------------------
// Stat cards
// ---------------------------------------------------------------------------

fn draw_stats(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let cols = Layout::horizontal([
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
        Constraint::Ratio(1, 4),
    ])
    .split(area);

    // Connection card.
    let (conn_value, conn_sub, conn_col) = if !app.signaling_connected() {
        (
            t!("未连接", "Disconnected"),
            t!(
                "信令服务器不可用 · 按 R 重新连接",
                "Signaling server unavailable · press R to reconnect"
            )
            .to_string(),
            TEXT_2,
        )
    } else {
        match &app.phase {
            ConnectionPhase::DirectConnected { .. } | ConnectionPhase::RelayConnected { .. } => {
                let room = app.room_code().unwrap_or_default();
                let sub = match app.path_mode() {
                    Some(punch_core::PathMode::Relay) => tf!(
                        "房间 {room} · 已通过 TURN 中继连接 {}",
                        "Room {room} · connected via TURN relay to {}",
                        app.peer_name()
                    ),
                    _ => tf!(
                        "房间 {room} · 已与 {} 建立直连",
                        "Room {room} · direct connection to {}",
                        app.peer_name()
                    ),
                };
                (t!("已连接", "Connected"), sub, app.phase_short().1)
            }
            ConnectionPhase::Punching => (
                t!("打洞中", "Punching"),
                tf!(
                    "正在与 {} 并发探测候选地址",
                    "Probing candidate addresses with {}",
                    app.peer_name()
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
                    "房间 {} 已就绪，等待对端加入",
                    "Room {} is ready; waiting for the peer to join",
                    app.room_code().unwrap_or_default()
                ),
                ACCENT,
            ),
            ConnectionPhase::Idle => match &app.room {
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
                        "信令已连接，可发送文件或加入房间",
                        "Signaling connected; send files or join a room"
                    )
                    .to_string(),
                    ACCENT,
                ),
            },
        }
    };
    stat_card(frame, cols[0], t!("连接状态", "Connection"), conn_value, &conn_sub, conn_col);

    // NAT card.
    let (nat_value, nat_sub, nat_col) = match &app.nat_report {
        Some(r) => (
            nat_label(r.nat).to_string(),
            format!(
                "{} · {} · {} ms",
                mapping_label(r.mapping),
                filtering_label(r.filtering),
                r.elapsed_ms
            ),
            nat_color(r.nat),
        ),
        None => (
            t!("探测中", "Detecting").to_string(),
            t!(
                "正在通过 STUN 式探测识别 NAT...",
                "Detecting NAT behavior with STUN-style probes..."
            )
            .to_string(),
            TEXT_3,
        ),
    };
    stat_card(frame, cols[1], t!("NAT 类型", "NAT Type"), &nat_value, &nat_sub, nat_col);

    // Path card.
    let (path_value, path_sub, path_col) = match &app.phase {
        ConnectionPhase::DirectConnected { local_addr, peer_addr, rtt_ms } => (
            t!("P2P 直连", "P2P Direct").to_string(),
            match rtt_ms {
                Some(ms) => format!("{local_addr} ⇄ {peer_addr} · {ms} ms"),
                None => format!("{local_addr} ⇄ {peer_addr}"),
            },
            GREEN,
        ),
        ConnectionPhase::RelayConnected { relay_addr, reason } => (
            t!("TURN 中继", "TURN Relay").to_string(),
            tf!(
                "{} · 中继 {relay_addr}",
                "{} · relay {relay_addr}",
                reason.short()
            ),
            AMBER,
        ),
        ConnectionPhase::RelayRequested { reason } | ConnectionPhase::RelayConnecting { reason, .. } => (
            t!("TURN 协商中", "TURN Negotiating").to_string(),
            reason.label().to_string(),
            AMBER,
        ),
        ConnectionPhase::Punching => (
            t!("打洞中", "Punching").to_string(),
            t!("优先尝试 UDP 打洞直连", "Trying direct UDP hole punching first").to_string(),
            BLUE,
        ),
        ConnectionPhase::ExchangingCandidates => (
            t!("协商中", "Negotiating").to_string(),
            t!("正在交换候选地址", "Exchanging candidate addresses").to_string(),
            BLUE,
        ),
        ConnectionPhase::WaitingForPeer { .. } => (
            "—".to_string(),
            t!(
                "等待对端加入后建立路径",
                "Path will be established after the peer joins"
            )
            .to_string(),
            TEXT_3,
        ),
        ConnectionPhase::Idle => (
            "—".to_string(),
            t!("尚未建立连接", "Not connected yet").to_string(),
            TEXT_3,
        ),
    };
    stat_card(frame, cols[2], t!("传输路径", "Transfer Path"), &path_value, &path_sub, path_col);

    // Download dir card.
    let dir_text = app.download_dir.display().to_string();
    let dir_name = app
        .download_dir
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| dir_text.clone());
    stat_card(
        frame,
        cols[3],
        t!("接收目录", "Download Dir"),
        &dir_name,
        &tf!("{dir_text} · d 更改", "{dir_text} · d to change"),
        ACCENT_SOFT,
    );
}

fn stat_card(frame: &mut Frame, area: Rect, title: &str, value: &str, sub: &str, value_color: u32) {
    let block = card_block(title, BORDER);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }
    let w = inner.width as usize;
    let lines = vec![
        Line::from(Span::styled(format!(" {}", fit(value, w.saturating_sub(1))), bold(value_color))),
        Line::from(Span::styled(format!(" {}", fit(sub, w.saturating_sub(1))), fg(TEXT_3))),
    ];
    frame.render_widget(Paragraph::new(lines), inner);
}

// ---------------------------------------------------------------------------
// Room card
// ---------------------------------------------------------------------------

fn draw_room_card(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let block = card_block(t!("房间", "Room"), BORDER);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }
    let w = inner.width as usize;
    let mut lines: Vec<Line<'static>> = Vec::new();

    let (role_text, status_text, status_color) = match &app.room {
        RoomStatus::None => (
            t!("未加入", "None"),
            t!("空闲", "Idle").to_string(),
            TEXT_3,
        ),
        RoomStatus::Joining { create, .. } => (
            t!("加入中", "Joining"),
            if *create {
                t!("正在创建房间", "Creating room").to_string()
            } else {
                t!("正在加入房间", "Joining room").to_string()
            },
            BLUE,
        ),
        RoomStatus::Waiting { .. } => (
            t!("房主", "Host"),
            t!("等待对端加入", "Waiting for peer").to_string(),
            ACCENT,
        ),
        RoomStatus::Paired { role, .. } => (
            room_role_label(*role),
            t!("已配对", "Paired").to_string(),
            GREEN,
        ),
    };
    let mut first = vec![
        Span::styled(t!(" 角色 ", " Role "), fg(TEXT_3)),
        Span::styled(format!("{role_text}  "), bold(TEXT)),
        Span::styled(t!("状态 ", "Status "), fg(TEXT_3)),
        Span::styled(status_text, bold(status_color)),
    ];
    if let Some(peer) = app.peer() {
        first.push(Span::styled(t!("  ·  对端 ", "  ·  Peer "), fg(TEXT_3)));
        first.push(Span::styled(peer.name.clone(), bold(TEXT)));
        first.push(Span::styled(
            if punch_core::i18n::is_zh() {
                format!("（{}）", nat_label(peer.nat))
            } else {
                format!(" ({})", nat_label(peer.nat))
            },
            fg(TEXT_2),
        ));
    }
    lines.push(Line::from(first));

    // Room code, six large cells.
    match app.room_code() {
        Some(code) => {
            let mut spans = vec![Span::styled(t!(" 房间码  ", " Room Code  "), fg(TEXT_3))];
            for ch in code.chars() {
                spans.push(Span::styled(
                    format!(" {ch} "),
                    Style::default()
                        .fg(color(ACCENT))
                        .bg(color(ACCENT_BG))
                        .add_modifier(Modifier::BOLD),
                ));
                spans.push(Span::raw(" "));
            }
            if matches!(app.room, RoomStatus::Waiting { .. }) {
                spans.push(Span::styled(
                    t!(
                        "  等待对端输入此码加入",
                        "  Waiting for the peer to enter this code"
                    ),
                    fg(TEXT_3),
                ));
            }
            lines.push(Line::from(spans));
        }
        None => {
            lines.push(Line::from(Span::styled(
                t!(
                    " 尚未创建或加入房间",
                    " No room created or joined yet"
                ),
                fg(TEXT_3),
            )));
        }
    }

    // Connection phase + peer endpoint details.
    let (phase_text, phase_color) = app.phase_short();
    let mut phase_spans = vec![
        Span::styled(t!(" 阶段 ", " Phase "), fg(TEXT_3)),
        Span::styled(phase_text, bold(phase_color)),
    ];
    if let ConnectionPhase::DirectConnected { peer_addr, .. } = &app.phase {
        phase_spans.push(Span::styled(
            tf!("  ·  对端 {peer_addr}", "  ·  peer {peer_addr}"),
            fg(TEXT_2),
        ));
    } else if let ConnectionPhase::RelayConnected { relay_addr, .. } = &app.phase {
        phase_spans.push(Span::styled(
            tf!("  ·  中继 {relay_addr}", "  ·  relay {relay_addr}"),
            fg(AMBER_TEXT),
        ));
    }
    lines.push(Line::from(phase_spans));

    if let Some(peer) = app.peer() {
        let addr = peer
            .public_addr
            .map(|a| a.to_string())
            .unwrap_or_else(|| t!("未知", "Unknown").into());
        lines.push(Line::from(vec![
            Span::styled(t!(" 对端 NAT ", " Peer NAT "), fg(TEXT_3)),
            Span::styled(
                format!("{}  ", nat_label(peer.nat)),
                fg(nat_color(peer.nat)),
            ),
            Span::styled(t!("公网 ", "Public "), fg(TEXT_3)),
            Span::styled(addr, fg(TEXT_2)),
        ]));
    }
    if let Some(report) = &app.nat_report {
        lines.push(Line::from(vec![
            Span::styled(t!(" 本端公网 ", " Local Public "), fg(TEXT_3)),
            Span::styled(report.public_addr.to_string(), fg(TEXT_2)),
        ]));
    }

    let hint = match &app.room {
        RoomStatus::None => t!(
            " 按 h 选择文件创建房间  ·  按 j 输入房间码加入",
            " h choose files to create a room  ·  j enter a room code to join"
        ),
        RoomStatus::Waiting { .. } => t!(
            " 等待对端加入  ·  l 离开并关闭房间",
            " Waiting for peer  ·  l leave and close room"
        ),
        RoomStatus::Joining { .. } => t!(
            " 正在与信令服务器协商房间...",
            " Negotiating room with the signaling server..."
        ),
        RoomStatus::Paired { .. } => t!(
            " 按 h 可继续发送文件（复用当前房间）  ·  l 离开房间",
            " h send more files (reuse current room)  ·  l leave room"
        ),
    };
    lines.push(Line::from(Span::styled(fit(hint, w), fg(TEXT_3))));

    frame.render_widget(Paragraph::new(lines), inner);
}

// ---------------------------------------------------------------------------
// Transfer card
// ---------------------------------------------------------------------------

fn draw_transfer_card(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let block = card_block(t!("文件传输", "File Transfer"), BORDER);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }
    let w = inner.width as usize;

    let Some(t) = &app.transfer else {
        let lines = vec![
            Line::from(""),
            Line::from(Span::styled(
                t!(" 还没有传输任务", " No transfer task yet"),
                bold(TEXT_2),
            )),
            Line::from(""),
            Line::from(Span::styled(
                fit(
                    t!(
                        " ① 发送方按 h 选择文件创建房间 → ② 接收方按 j 输入房间码 → ③ 自动打洞并传输",
                        " ① Sender presses h to pick files and create a room → ② Receiver presses j to enter the code → ③ Automatic hole punching and transfer"
                    ),
                    w,
                ),
                fg(TEXT_3),
            )),
        ];
        frame.render_widget(Paragraph::new(lines), inner);
        return;
    };

    let (state_fg, state_bg) = transfer_state_colors(t.state);
    let mut lines: Vec<Line<'static>> = Vec::new();

    // Line 1: state pill + direction + file name.
    let (arrow, dir_color) = match t.direction {
        Direction::Send => ("↑", ACCENT),
        Direction::Receive => ("↓", BLUE),
    };
    let batch_suffix = if t.batch_total > 1 {
        format!(" ({}/{})", t.batch_index, t.batch_total)
    } else {
        String::new()
    };
    let name_text = format!("{}{}", t.file_name, batch_suffix);
    let reserved = 2 + 4 + 2 + 4 + 2;
    lines.push(Line::from(vec![
        Span::styled(
            format!(" {} ", t.state.label()),
            Style::default()
                .fg(color(state_fg))
                .bg(color(state_bg))
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  "),
        Span::styled(format!("{arrow} {}", t.direction.label()), bold(dir_color)),
        Span::raw("  "),
        Span::styled(fit(&name_text, w.saturating_sub(reserved)), bold(TEXT)),
    ]));

    // Line 2: size · path · batch.
    let path_str = t.path.map(|p| p.label()).unwrap_or(t!("尚未连接", "Not connected"));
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
    lines.push(Line::from(Span::styled(
        fit(
            &format!(" {} · {}{}", format_size(t.total_bytes), path_str, batch_note),
            w,
        ),
        fg(TEXT_2),
    )));

    // Line 3: progress bar.
    let fraction = t.fraction().clamp(0.0, 1.0);
    let percent = (fraction * 100.0).round() as u32;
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
    let bar_w = w.saturating_sub(34).clamp(8, 64);
    let filled = ((fraction as f64) * bar_w as f64).round() as usize;
    let filled = filled.min(bar_w);
    lines.push(Line::from(vec![
        Span::raw(" "),
        Span::styled("█".repeat(filled), fg(bar_color)),
        Span::styled("░".repeat(bar_w - filled), fg(0x2A323C)),
        Span::raw("  "),
        Span::styled(format!("{percent:>3}%"), bold(TEXT)),
        Span::styled(
            format!("  {} / {}", format_size(t.bytes_done), format_size(t.total_bytes)),
            fg(TEXT_2),
        ),
    ]));

    // Line 4: speed / status.
    let status_line = match t.state {
        TransferState::Sending | TransferState::Receiving => {
            let speed = format!("{} /s", format_size(t.speed_bps.max(0.0) as u64));
            match t.eta_secs {
                Some(secs) => tf!("{speed} · 剩余 {}", "{speed} · ETA {}", format_eta(secs)),
                None => speed,
            }
        }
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
        TransferState::Completed => {
            t!("传输完成，校验通过", "Transfer complete; checksum verified").to_string()
        }
        TransferState::Rejected => t!("对方未接收", "Rejected by peer").to_string(),
        TransferState::Failed => t!("传输失败", "Transfer failed").to_string(),
        TransferState::Canceled => t!("已取消", "Canceled").to_string(),
    };
    lines.push(Line::from(Span::styled(
        fit(&format!(" {status_line}"), w),
        bold(state_fg),
    )));

    if let Some(msg) = &t.message {
        if !msg.trim().is_empty() {
            lines.push(Line::from(Span::styled(
                fit(&format!(" {msg}"), w),
                fg(TEXT_2),
            )));
        }
    }
    if let Some(saved) = &t.saved_to {
        lines.push(Line::from(Span::styled(
            fit(&tf!(" 已保存至 {}", " Saved to {}", saved.display()), w),
            fg(GREEN),
        )));
    }

    // Pending incoming offer prompt.
    if app.pending_offer_id().is_some() {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            fit(
                t!(
                    " 收到文件请求：a 接受并接收  ·  A 全部接受本批  ·  r 拒绝",
                    " Incoming file request: a accept  ·  A accept whole batch  ·  r reject"
                ),
                w,
            ),
            bold(AMBER_TEXT),
        )));
    }

    frame.render_widget(Paragraph::new(lines), inner);
}

// ---------------------------------------------------------------------------
// History card
// ---------------------------------------------------------------------------

fn draw_history_card(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let block = card_block(t!("传输记录", "Transfer History"), BORDER);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }
    let w = inner.width as usize;
    let max_rows = inner.height as usize;

    if app.history.is_empty() {
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                t!(" 暂无传输记录", " No transfer history"),
                fg(TEXT_3),
            ))),
            inner,
        );
        return;
    }

    let name_w = w.saturating_sub(46).clamp(8, 36);
    let mut lines: Vec<Line<'static>> = Vec::new();
    for item in app.history.iter().take(max_rows) {
        let rec = &item.record;
        let (sfg, _) = transfer_state_colors(rec.state);
        let arrow = match rec.direction {
            Direction::Send => "↑",
            Direction::Receive => "↓",
        };
        let path_label = rec.path.map(|p| p.label()).unwrap_or("—");
        lines.push(Line::from(vec![
            Span::styled(format!(" {} ", item.time), fg(TEXT_3)),
            Span::styled(arrow, bold(if rec.direction == Direction::Send { ACCENT } else { BLUE })),
            Span::raw(" "),
            Span::styled(fit(&rec.file_name, name_w), fg(TEXT)),
            Span::styled(format!("  {}", format_size(rec.total_bytes)), fg(TEXT_3)),
            Span::raw("  "),
            Span::styled(rec.state.label().to_string(), bold(sfg)),
            Span::styled(format!("  {path_label}"), fg(TEXT_3)),
        ]));
    }
    frame.render_widget(Paragraph::new(lines), inner);
}

// ---------------------------------------------------------------------------
// Log card
// ---------------------------------------------------------------------------

fn draw_logs_card(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let inner_h = area.height.saturating_sub(2) as usize;
    let total = app.logs.len();
    let max_scroll = total.saturating_sub(inner_h);
    let scroll = app.log_scroll.min(max_scroll);
    let title = if scroll > 0 {
        tf!(
            "活动日志 · 上翻 {scroll} 行（End 回到底部）",
            "Activity Log · {scroll} lines up (End to return to bottom)"
        )
    } else {
        t!("活动日志", "Activity Log").to_string()
    };
    let block = card_block(&title, BORDER);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.width == 0 || inner.height == 0 {
        return;
    }

    let end = total - scroll;
    let start = end.saturating_sub(inner.height as usize);
    let mut lines: Vec<Line<'static>> = Vec::new();
    for entry in &app.logs[start..end] {
        let lc = level_color(entry.level);
        let glyph = match entry.level {
            punch_core::LogLevel::Info => "·",
            punch_core::LogLevel::Success => "✓",
            punch_core::LogLevel::Warn => "!",
            punch_core::LogLevel::Error => "✗",
        };
        lines.push(Line::from(vec![
            Span::styled(format!(" {} ", entry.time), fg(TEXT_3)),
            Span::styled(glyph, bold(lc)),
            Span::raw(" "),
            Span::styled(entry.message.clone(), fg(lc)),
        ]));
    }
    frame.render_widget(Paragraph::new(lines), inner);
}

// ---------------------------------------------------------------------------
// Footer
// ---------------------------------------------------------------------------

fn draw_footer(frame: &mut Frame, area: Rect, app: &TuiApp) {
    let mut hints: Vec<(&str, &str)> = vec![
        ("h", t!("发送", "Send")),
        ("j", t!("加入", "Join")),
        ("a", t!("接受", "Accept")),
        ("A", t!("全收", "All")),
        ("r", t!("拒绝", "Reject")),
        ("c", t!("取消", "Cancel")),
        ("l", t!("离开", "Leave")),
        ("e", t!("服务器", "Server")),
        ("d", t!("目录", "Dir")),
        ("R", t!("重连", "Reconnect")),
        ("g", t!("语言", "Lang")),
        ("q", t!("退出", "Quit")),
    ];
    if app.modal.is_some() {
        hints.clear();
    }
    let mut spans: Vec<Span<'static>> = vec![Span::raw(" ")];
    for (i, (key, desc)) in hints.iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", fg(TEXT_3)));
        }
        spans.push(Span::styled(*key, bold(ACCENT)));
        spans.push(Span::styled(format!(" {desc}"), fg(TEXT_2)));
    }
    let left = Line::from(spans);

    if let Some((text, _)) = &app.toast {
        let toast_text = format!("✓ {text} ");
        let toast_w = (toast_text.chars().count() as u16 + 1).min(area.width / 2);
        let cols = Layout::horizontal([Constraint::Min(0), Constraint::Length(toast_w)]).split(area);
        frame.render_widget(Paragraph::new(left), cols[0]);
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                fit(&toast_text, toast_w as usize),
                bold(ACCENT),
            ))),
            cols[1],
        );
    } else {
        frame.render_widget(Paragraph::new(left), area);
    }
}

// ---------------------------------------------------------------------------
// Modal
// ---------------------------------------------------------------------------

fn draw_modal(frame: &mut Frame, area: Rect, modal: &Modal) {
    let width = (area.width.saturating_sub(8)).min(78);
    let height = 6;
    let rect = Rect {
        x: area.x + (area.width - width) / 2,
        y: area.y + (area.height - height) / 2,
        width,
        height,
    };
    frame.render_widget(Clear, rect);

    let (title, prompt) = match modal.kind {
        ModalKind::Host => (
            t!("选择要发送的文件", "Choose files to send"),
            t!(
                "输入文件路径（多个用空格分隔，含空格的路径请加双引号）",
                "Enter file paths (space-separated; quote paths containing spaces)"
            ),
        ),
        ModalKind::Join => (
            t!("加入房间", "Join Room"),
            t!(
                "输入 6 位房间码（字母与数字）",
                "Enter the 6-character room code (letters and digits)"
            ),
        ),
        ModalKind::Server => (
            t!("更改信令服务器", "Change Signaling Server"),
            t!(
                "地址示例：example.com:9700 或 ws://host:9700/ws",
                "Examples: example.com:9700 or ws://host:9700/ws"
            ),
        ),
        ModalKind::DownloadDir => (
            t!("更改接收目录", "Change Download Directory"),
            t!(
                "输入接收文件的保存目录",
                "Enter the directory where received files are saved"
            ),
        ),
    };

    let block = Block::bordered()
        .border_style(fg(ACCENT_BORDER))
        .style(Style::default().bg(color(BG_CARD_ALT)).fg(color(TEXT)))
        .title(Line::from(Span::styled(format!(" {title} "), bold(ACCENT))));
    let inner = block.inner(rect);
    frame.render_widget(block, rect);
    if inner.width == 0 || inner.height == 0 {
        return;
    }
    let w = inner.width as usize;

    let input_w = w.saturating_sub(4);
    let (shown, col) = modal.input.visible(input_w);
    let before: String = shown.chars().take(col).collect();
    let cursor_ch: String = shown
        .chars()
        .nth(col)
        .map(|c| c.to_string())
        .unwrap_or_else(|| " ".to_string());
    let after: String = shown.chars().skip(col + 1).collect();

    let input_line = Line::from(vec![
        Span::styled(" ▸ ", bold(ACCENT)),
        Span::styled(before, fg(TEXT)),
        Span::styled(
            cursor_ch,
            Style::default()
                .fg(color(BG_INPUT))
                .bg(color(ACCENT))
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(after, fg(TEXT)),
    ]);

    let msg_line = match &modal.error {
        Some(err) => Line::from(Span::styled(format!(" ✗ {}", fit(err, w.saturating_sub(3))), fg(RED))),
        None => Line::from(Span::styled(
            t!(
                " Enter 确认  ·  Esc 取消  ·  Ctrl+U 清空",
                " Enter confirm  ·  Esc cancel  ·  Ctrl+U clear"
            ),
            fg(TEXT_3),
        )),
    };

    let lines = vec![
        Line::from(Span::styled(format!(" {}", fit(prompt, w.saturating_sub(1))), fg(TEXT_2))),
        input_line,
        Line::from(Span::styled(
            fit(&format!(" {}", "─".repeat(w.saturating_sub(2))), w),
            fg(0x1A1F25),
        )),
        msg_line,
    ];
    frame.render_widget(Paragraph::new(lines), inner);
}
