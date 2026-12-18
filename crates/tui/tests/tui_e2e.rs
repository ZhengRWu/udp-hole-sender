//! End-to-end test of the TUI client against a real `punchd` server and real
//! UDP sockets: two `TuiApp` instances drive the real engine, render through a
//! Ratatui `TestBackend`, and a file is transferred with manual acceptance via
//! the same key presses a user would type.

use std::net::UdpSocket as StdUdpSocket;
use std::time::{Duration, Instant};

use punch_core::TransferState;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use udp_punch_tui::app::{LaunchOptions, TuiApp};
use udp_punch_tui::ui;

const WIDTH: u16 = 120;
const HEIGHT: u16 = 36;

fn free_udp_port() -> u16 {
    StdUdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn render(app: &TuiApp) -> String {
    let backend = TestBackend::new(WIDTH, HEIGHT);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| ui::draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer().clone();
    let area = buffer.area;
    let mut out = String::new();
    for y in 0..area.height {
        let mut x = 0;
        while x < area.width {
            let cell = &buffer[(x, y)];
            let symbol = cell.symbol();
            out.push_str(symbol);
            // A wide (CJK) symbol covers the next cell, which was reset to a
            // blank placeholder by the buffer.
            let width = ratatui::text::Span::raw(symbol).width().max(1) as u16;
            x += width;
        }
        out.push('\n');
    }
    out
}

fn press(app: &mut TuiApp, code: KeyCode) {
    app.handle_key(KeyEvent::new(code, KeyModifiers::NONE));
}

#[test]
fn tui_direct_transfer_with_manual_accept() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let stun_port = free_udp_port();
    let mut stun_alt_port = free_udp_port();
    while stun_alt_port == stun_port {
        stun_alt_port = free_udp_port();
    }
    let signaling_port = free_tcp_port();
    let config = punch_server::ServerConfig {
        host: "127.0.0.1".parse().unwrap(),
        advertise_ip: "127.0.0.1".parse().unwrap(),
        signaling_port,
        stun_port,
        stun_alt_port,
        relay_port: 0,
        alt_ip: Some("127.0.0.2".parse().unwrap()),
    };
    let (_server, bound) = rt.block_on(punch_server::spawn(config)).expect("spawn server");
    let ws_url = bound.ws_url.clone();

    let src_dir = tempfile::tempdir().unwrap();
    let file_path = src_dir.path().join("tui-demo.bin");
    let data: Vec<u8> = (0..1_500_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&file_path, &data).unwrap();

    let host_dir = tempfile::tempdir().unwrap();
    let guest_dir = tempfile::tempdir().unwrap();

    let mut host = TuiApp::new(LaunchOptions {
        server_url: ws_url.clone(),
        name: "TUI发送端".into(),
        download_dir: host_dir.path().to_path_buf(),
        auto_host: vec![file_path.clone()],
        auto_join: None,
        force_relay: false,
        preferred_room: Some("TUK234".into()),
        auto_accept: false,
    });
    // Wait until the host has created the room (like a real user reading the
    // room code before the receiver types it in).
    let setup_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < setup_deadline {
        host.drain_events();
        if matches!(host.room, punch_core::RoomStatus::Waiting { .. }) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        matches!(host.room, punch_core::RoomStatus::Waiting { .. }),
        "host never created the room: {:?}",
        host.room
    );
    let waiting_screen = render(&host);
    assert!(
        waiting_screen.contains("等待对端输入此码加入"),
        "room card did not render waiting state:\n{waiting_screen}"
    );

    let mut guest = TuiApp::new(LaunchOptions {
        server_url: ws_url,
        name: "TUI接收端".into(),
        download_dir: guest_dir.path().to_path_buf(),
        auto_host: Vec::new(),
        auto_join: Some("TUK234".into()),
        force_relay: false,
        preferred_room: None,
        auto_accept: false,
    });

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut saw_offer_prompt = false;
    let mut completed = false;
    while Instant::now() < deadline {
        host.drain_events();
        guest.drain_events();

        if !saw_offer_prompt && guest.pending_offer_id().is_some() {
            let screen = render(&guest);
            assert!(
                screen.contains("收到文件请求"),
                "offer prompt not rendered:\n{screen}"
            );
            assert!(screen.contains("tui-demo.bin"), "file name missing:\n{screen}");
            assert!(screen.contains("a 接受并接收"), "accept hint missing:\n{screen}");
            saw_offer_prompt = true;
            press(&mut guest, KeyCode::Char('a'));
        }

        if guest
            .history
            .iter()
            .any(|h| h.record.state == TransferState::Completed)
        {
            completed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    if !saw_offer_prompt || !completed {
        for (label, app) in [("HOST", &host), ("GUEST", &guest)] {
            eprintln!("==== {label} room={:?} phase={:?}", app.room, app.phase);
            for log in &app.logs {
                eprintln!("  [{}] {:?} {}", log.time, log.level, log.message);
            }
        }
    }
    assert!(saw_offer_prompt, "guest never saw the incoming offer");
    assert!(completed, "transfer did not complete before timeout");

    let saved = guest_dir.path().join("tui-demo.bin");
    assert_eq!(std::fs::read(&saved).unwrap(), data, "received bytes differ");

    let screen = render(&guest);
    assert!(screen.contains("传输完成"), "completed state not rendered:\n{screen}");
    assert!(screen.contains("传输记录"), "history panel missing:\n{screen}");
    assert!(screen.contains("TUI发送端"), "peer name missing:\n{screen}");

    // Room stays open after the transfer: the original receiver can now send
    // back using the `h` modal, which exercises the modal input rendering.
    press(&mut guest, KeyCode::Char('h'));
    let screen = render(&guest);
    assert!(
        screen.contains("选择要发送的文件"),
        "host modal not rendered:\n{screen}"
    );
    guest.handle_paste(&format!("\"{}\"", file_path.display()));
    let screen = render(&guest);
    assert!(screen.contains("tui-demo.bin"), "pasted path not rendered:\n{screen}");
    press(&mut guest, KeyCode::Esc);
    assert!(guest.modal.is_none(), "Esc must close the modal");

    // English rendering: every panel follows the language setting.
    punch_core::i18n::set_current(punch_core::i18n::Lang::En);
    let screen = render(&guest);
    assert!(
        screen.contains("Transfer History"),
        "English history panel missing:
{screen}"
    );
    assert!(
        screen.contains("Completed"),
        "English completed state missing:
{screen}"
    );
    punch_core::i18n::set_current(punch_core::i18n::Lang::Zh);
}
