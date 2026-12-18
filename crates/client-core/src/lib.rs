//! Headless networking core for the UDP hole-punching file transfer client.
//!
//! The engine runs on its own Tokio runtime thread. UI code only sends
//! [`Command`]s and consumes [`CoreEvent`]s, which keeps the GPUI render loop
//! completely independent from networking.

pub mod config;
pub mod engine;
pub mod i18n;
pub mod io;
pub mod nat;
pub mod transfer;
pub mod types;
pub mod util;

pub use engine::Engine;
pub use io::UdpIo;
pub use types::{
    Command, ConnectionPhase, CoreEvent, Direction, EngineConfig, LogLevel, PathMode, RelayReason,
    RoomRole, RoomStatus, SignalingState, TransferRecord, TransferSnapshot, TransferState,
};
