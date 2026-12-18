use std::net::{IpAddr, Ipv4Addr};

use anyhow::{bail, Context};
use clap::Parser;
use punch_server::{spawn, ServerConfig};
use tracing_subscriber::EnvFilter;

/// UDP 打洞文件传输 —— 信令 / NAT 探测 / TURN 中继服务器（无界面）
#[derive(Parser, Debug, Clone)]
#[command(name = "punchd", version, about)]
struct Args {
    /// 监听 IP。本机测试用 127.0.0.1；对外提供服务可用 0.0.0.0 或内网网卡 IP
    #[arg(long, default_value = "127.0.0.1")]
    host: IpAddr,

    /// 通告给客户端的公网/可达 IP。缺省时：host 非通配地址则用 host，否则自动探测本机 IP
    #[arg(long)]
    advertise: Option<IpAddr>,

    /// 信令 WebSocket 端口（TCP）
    #[arg(long, default_value_t = 9700)]
    signaling_port: u16,

    /// NAT 探测主端口（UDP，同时也是默认的信令端口号）
    #[arg(long, default_value_t = 9700)]
    stun_port: u16,

    /// NAT 探测备用端口（UDP，与主端口同 IP、不同端口）
    #[arg(long, default_value_t = 9701)]
    stun_alt_port: u16,

    /// TURN 兜底中继端口（UDP）
    #[arg(long, default_value_t = 9710)]
    relay_port: u16,

    /// 第二个 IP，用于区分全锥型 / 限制型（建议公网部署时配置；本机回环默认使用 127.0.0.2）
    #[arg(long)]
    alt_ip: Option<IpAddr>,

    /// 禁用第二个 IP 的 NAT 探测（只使用备用端口测试；此时全锥型会被保守判为限制型）
    #[arg(long)]
    no_alt_ip: bool,
}

fn detect_local_ip() -> Option<IpAddr> {
    let sock = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    sock.connect((Ipv4Addr::new(8, 8, 8, 8), 80)).ok()?;
    sock.local_addr().ok().map(|a| a.ip())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let args = Args::parse();
    if args.stun_port == args.stun_alt_port {
        bail!("--stun-port 与 --stun-alt-port 不能相同");
    }

    let advertise_ip = match args.advertise {
        Some(ip) => ip,
        None if !args.host.is_unspecified() => args.host,
        None => detect_local_ip().context("无法自动探测本机 IP，请通过 --advertise 指定")?,
    };

    // Local loopback runs default to 127.0.0.2 as the alternate IP so all four
    // NAT types can be distinguished without extra configuration. Public
    // deployments must pass --alt-ip explicitly (or accept the conservative
    // classification).
    let alt_ip = if args.no_alt_ip {
        None
    } else {
        args.alt_ip.or_else(|| {
            args.host
                .is_loopback()
                .then(|| IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)))
        })
    };

    let config = ServerConfig {
        host: args.host,
        advertise_ip,
        signaling_port: args.signaling_port,
        stun_port: args.stun_port,
        stun_alt_port: args.stun_alt_port,
        relay_port: args.relay_port,
        alt_ip,
    };

    let (_handle, bound) = spawn(config).await?;

    println!("punchd 已启动");
    println!("  信令 WebSocket : {}", bound.ws_url);
    println!(
        "  健康检查       : http://{}:{}/health",
        advertise_ip,
        bound.signaling.port()
    );
    println!("  NAT 探测主地址 : {}", bound.nat_config.primary);
    println!(
        "  NAT 探测备用IP : {}",
        bound
            .nat_config
            .alt_ip
            .map(|a| a.to_string())
            .unwrap_or_else(|| "未启用（全锥型将被保守判定）".into())
    );
    println!("  NAT 探测备用端口: {}", bound.nat_config.alt_port);
    println!("  TURN 中继地址  : {}", bound.relay);
    println!();
    println!("客户端启动示例:");
    println!("  udp-punch --server {}", bound.ws_url);
    println!("  udp-punch --server {} --name 节点A", bound.ws_url);

    let _ = tokio::signal::ctrl_c().await;
    println!("正在关闭 punchd ...");
    Ok(())
}
