//! Terminal (TUI) client for the UDP hole-punching file transfer tool.
//!
//! Reuses the same headless `punch-core` engine and persisted config as the
//! GPUI desktop client, rendering a dashboard with Ratatui.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use punch_core::config;
use ratatui::crossterm::event::{
    self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEventKind,
    KeyModifiers,
};
use ratatui::crossterm::execute;
use ratatui::{DefaultTerminal, Frame};
use udp_punch_tui::app::{LaunchOptions, TuiApp};
use udp_punch_tui::ui;

/// UDP 打洞文件传输客户端（终端 TUI 界面）
#[derive(Parser, Debug, Clone)]
#[command(name = "udp-punch-tui", version, about)]
struct Args {
    /// 信令服务器 WebSocket 地址；不传则使用上次保存的地址（首次启动为 ws://127.0.0.1:9700/ws）
    #[arg(long)]
    server: Option<String>,

    /// 节点名称（连接后会自动追加 4 位随机后缀）
    #[arg(long, default_value = "节点")]
    name: String,

    /// 接收文件的保存目录，默认是当前目录下的 received
    #[arg(long)]
    download_dir: Option<PathBuf>,

    /// 启动并连上信令服务器后，自动创建房间并依次发送这些文件（可传多个文件）
    #[arg(long, num_args = 1.., value_name = "FILE")]
    auto_host: Vec<PathBuf>,

    /// 启动并连上信令服务器后，自动加入指定房间
    #[arg(long)]
    auto_join: Option<String>,

    /// 与 --auto-host 搭配：指定创建房间时使用的 6 位房间码
    #[arg(long)]
    room: Option<String>,

    /// 强制使用 TURN 中继（不尝试直连打洞），用于验证兜底链路或直连 UDP 被封锁的网络
    #[arg(long)]
    force_relay: bool,

    /// 自动接受收到的文件请求（默认需要按 a 接受）
    #[arg(long)]
    auto_accept: bool,

    /// 界面语言：zh 或 en；不传则使用上次保存的语言（默认中文）
    #[arg(long)]
    lang: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Precedence: explicit --server for this run > address saved from the UI > default.
    // The receive directory follows the same rule: --download-dir > UI-saved > <cwd>/received.
    let saved = config::load();
    let lang = args
        .lang
        .as_deref()
        .and_then(punch_core::i18n::Lang::parse)
        .or(saved.language)
        .unwrap_or_default();
    punch_core::i18n::set_current(lang);
    let default_name = punch_core::i18n::tr("节点", "Node").to_string();
    let download_dir = args
        .download_dir
        .or_else(|| saved.download_dir.clone())
        .unwrap_or_else(|| {
            std::env::current_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join("received")
        });
    let initial_server = args
        .server
        .as_deref()
        .and_then(|raw| config::normalize_server_url(raw).ok())
        .unwrap_or(saved.server_url);

    let launch = LaunchOptions {
        server_url: initial_server,
        name: if args.name == "节点" && lang == punch_core::i18n::Lang::En {
            default_name
        } else {
            args.name
        },
        download_dir,
        auto_host: args.auto_host,
        auto_join: args.auto_join,
        force_relay: args.force_relay,
        preferred_room: args.room,
        auto_accept: args.auto_accept,
    };

    let mut terminal = ratatui::try_init()
        .context(punch_core::i18n::tr(
            "无法初始化终端（请在交互式终端中运行）",
            "Cannot initialize the terminal (run this in an interactive terminal)",
        ))?;
    let _ = execute!(std::io::stdout(), EnableBracketedPaste);
    let result = run(&mut terminal, launch);
    let _ = execute!(std::io::stdout(), DisableBracketedPaste);
    ratatui::restore();
    result
}

fn run(terminal: &mut DefaultTerminal, launch: LaunchOptions) -> anyhow::Result<()> {
    let mut app = TuiApp::new(launch);
    loop {
        app.drain_events();
        terminal.draw(|frame: &mut Frame| ui::draw(frame, &app))?;
        if app.should_quit {
            break;
        }
        if event::poll(Duration::from_millis(40))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => {
                    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
                    if ctrl && key.code == KeyCode::Char('c') {
                        app.should_quit = true;
                    } else {
                        app.handle_key(key);
                    }
                }
                Event::Paste(text) => app.handle_paste(&text),
                _ => {}
            }
        }
    }
    Ok(())
}
