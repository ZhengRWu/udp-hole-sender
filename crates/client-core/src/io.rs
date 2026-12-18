//! Datagram transport abstraction.
//!
//! Production uses a real `tokio::net::UdpSocket`. Tests plug in
//! [`UdpIo::Channel`] and forward datagrams through a simulated NAT (see
//! `tests/nat_matrix.rs`), which lets the very same engine code run behind
//! Full Cone / Restricted / Port-Restricted / Symmetric NAT emulators.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::UdpSocket;
use tokio::sync::mpsc;

pub enum UdpIo {
    Socket(Arc<UdpSocket>),
    Channel {
        out_tx: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
        in_rx: mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>,
        local: SocketAddr,
    },
}

impl UdpIo {
    /// Create a channel-backed transport. Datagrams written with `send_to`
    /// appear on `out_rx`; datagrams sent on `in_tx` are returned by `recv_from`.
    pub fn channel(
        local: SocketAddr,
        out_tx: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
        in_rx: mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>,
    ) -> Self {
        UdpIo::Channel {
            out_tx,
            in_rx,
            local,
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        match self {
            UdpIo::Socket(sock) => sock
                .local_addr()
                .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0))),
            UdpIo::Channel { local, .. } => *local,
        }
    }

    pub async fn send_to(&self, buf: &[u8], dst: SocketAddr) -> io::Result<usize> {
        match self {
            UdpIo::Socket(sock) => sock.send_to(buf, dst).await,
            UdpIo::Channel { out_tx, .. } => {
                out_tx
                    .send((buf.to_vec(), dst))
                    .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "virtual link closed"))?;
                Ok(buf.len())
            }
        }
    }

    /// Receive one datagram. Cancel-safe for both variants.
    pub async fn recv_from(&mut self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        match self {
            UdpIo::Socket(sock) => sock.recv_from(buf).await,
            UdpIo::Channel { in_rx, .. } => {
                let (data, src) = in_rx
                    .recv()
                    .await
                    .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "virtual link closed"))?;
                let n = data.len().min(buf.len());
                buf[..n].copy_from_slice(&data[..n]);
                Ok((n, src))
            }
        }
    }
}
