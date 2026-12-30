//! GPUI desktop client for the UDP hole-punching file transfer tool.
//!
//! On Windows this is a GUI-subsystem binary so launching `udp-punch.exe` never
//! opens a console window.

#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

mod app;
mod text_field;
mod theme;

use punch_core::config;

use std::borrow::Cow;
use std::path::PathBuf;

use clap::Parser;
use gpui::{
    App, AppContext, AssetSource, Bounds, Result as GpuiResult, SharedString, TaskExt,
    TitlebarOptions, WindowBounds, WindowOptions, px, size,
};
use gpui_platform::application;

use crate::app::{AppView, LaunchOptions};

const APP_ICON_PNG: &[u8] = include_bytes!("../../../assets/icon.png");

/// Embedded assets for GPUI `img()` elements (the brand logo in the top bar).
struct AppAssets;

impl AssetSource for AppAssets {
    fn load(&self, path: &str) -> GpuiResult<Option<Cow<'static, [u8]>>> {
        if path == "icons/app.png" {
            Ok(Some(Cow::Borrowed(APP_ICON_PNG)))
        } else {
            Ok(None)
        }
    }

    fn list(&self, _path: &str) -> GpuiResult<Vec<SharedString>> {
        Ok(vec![])
    }
}

/// UDP 打洞文件传输客户端（GPUI 界面）
#[derive(Parser, Debug, Clone)]
#[command(name = "udp-punch", version, about)]
struct Args {
    /// 信令服务器 WebSocket 地址；不传则使用上次在界面中保存的地址（首次启动为 ws://127.0.0.1:9700/ws）
    #[arg(long)]
    server: Option<String>,

    /// 节点名称（连接后会自动追加 4 位随机后缀）
    #[arg(long, default_value = "节点")]
    name: String,

    /// 接收文件的保存目录，默认是当前目录下的 received
    #[arg(long)]
    download_dir: Option<PathBuf>,

    /// 启动并连上信令服务器后，自动创建房间并依次发送这些文件（可传多个文件；跳过文件选择框，便于演示/自动化）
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

    /// 自动接受收到的文件请求（默认需要在界面中点击“接受并接收”）
    #[arg(long)]
    auto_accept: bool,

    /// 界面语言：zh 或 en；不传则使用上次保存的语言（默认中文）
    #[arg(long)]
    lang: Option<String>,
}

fn main() {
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

    let node_name = if args.name == "节点" && lang == punch_core::i18n::Lang::En {
        "Node".to_string()
    } else {
        args.name
    };
    let window_title = format!(
        "{} · {node_name}",
        punch_core::i18n::tr("UDP 打洞文件传输", "UDP Hole-Punch File Transfer")
    );
    let launch = LaunchOptions {
        server_url: initial_server,
        name: node_name,
        download_dir,
        auto_host: args.auto_host,
        auto_join: args.auto_join,
        force_relay: args.force_relay,
        preferred_room: args.room,
        auto_accept: args.auto_accept,
    };

    application().with_assets(AppAssets).run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(1340.0), px(840.0)), cx);
        let launch = launch.clone();
        let window_title = window_title.clone();
        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                window_min_size: Some(size(px(1140.0), px(740.0))),
                #[cfg(target_os = "linux")]
                icon: Some(std::sync::Arc::new(
                    image::load_from_memory(APP_ICON_PNG)
                        .expect("valid embedded app icon")
                        .to_rgba8(),
                )),
                // No native Windows title bar: the app draws its own top bar with
                // minimize / fullscreen / close buttons and a draggable region.
                titlebar: Some(TitlebarOptions {
                    title: Some(window_title.clone().into()),
                    appears_transparent: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            move |window, cx| {
                let view = cx.new(|cx| AppView::new(cx, launch.clone()));
                let focus = view.read(cx).room_focus();
                window.focus(&focus, cx);
                view
            },
        )
        .detach_and_log_err(cx);
        cx.activate(true);
    });
}
