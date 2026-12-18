# UDP Hole-Punching File Transfer (Rust + GPUI)

[简体中文](README.md) | English

A peer-to-peer file transfer program written in Rust: a **headless signaling / TURN server `punchd`** + a **GPUI dark-dashboard desktop client `udp-punch`** + a **terminal TUI client `udp-punch-tui`** (shares the same `punch-core` engine and configuration file as the GPUI client; suited for SSH, servers and pure-terminal environments).

The client first detects its NAT type via STUN-style probing, then exchanges candidates through the signaling server and prefers **direct UDP hole punching**. When the NAT combination cannot connect directly or punching times out, it automatically falls back to a **TURN-style UDP relay** and makes this obvious in the UI.

The visual style follows the provided database-tool screenshot: near-black canvas, charcoal cards, 1px subtle borders, teal / blue / amber accents, left tree sidebar + top stat cards + quick start + room actions + transfer progress + logs + history.

## Screenshots

All screenshots below were captured from a real `punchd` + two `udp-punch` windows (12–30 MB files over loopback with real UDP sockets). The TURN screenshots use `--force-relay` to trigger the fallback deterministically; automatic fallback is covered by the end-to-end tests.

| P2P direct · host waiting for confirmation | P2P direct · receiver confirming request | TURN relay fallback · receiving |
|---|---|---|
| ![](docs/screenshots/01-direct-host.png) | ![](docs/screenshots/02-direct-guest-offer.png) | ![](docs/screenshots/04-turn-fallback.png) |

Receiver finished over P2P direct (BLAKE3 verified, record archived):

![P2P direct receive completed](docs/screenshots/03-direct-guest-completed.png)

When TURN fallback is active, the amber top banner, top-bar tag, "Transfer path" card (`TURN 中继`), room badge and transfer history all update at once; the screenshot below shows the receiver after completion in the same scenario:

![TURN relay fallback completed](docs/screenshots/05-turn-completed.png)

---

## Features

- **Signaling server (headless)**: WebSocket `/ws` room pairing, candidate forwarding and TURN session allocation; NAT probing and the UDP relay run in the same process.
- **NAT detection & classification**: STUN-style probing over the same UDP socket, supporting **Full Cone / Restricted Cone / Port-Restricted Cone / Symmetric**. Probing completes before the signaling handshake and the result is shown in the client.
- **NAT pair handling**: see the matrix below. Symmetric × Full Cone connects directly through source-address latching; Symmetric × Restricted / Port-Restricted / Symmetric goes straight to the TURN relay.
- **Refresh NAT mapping before punching**: once a room is paired and before candidates are exchanged, a STUN request is sent from the same UDP socket to the server's primary probe port to refresh the public mapping and update `public_addr`. This avoids stale NAT port mappings after an idle period (commonly 30–120 seconds), which would make punching aim at an old external port and fail (especially common when both sides are behind port-restricted NATs).
- **Signaling keepalive**: while a host waits for a peer or hashes a large file, the signaling WebSocket is completely idle and cloud gateways / NATs silently drop idle connections, surfacing as `os error 10054` when the room is created after hashing finishes. The client now sends a WebSocket protocol-level Ping every 15 seconds (every server version answers it automatically, including older `punchd` builds) and only declares the link dead after 50 seconds without a response. Checksums are always computed on a background thread and never block signaling. If the peer joined and punched through before hashing finished, the file offer is sent immediately once hashing completes.
- **Automatic reconnect**: after signaling disconnects the client reconnects with 0.5–10 s backoff and automatically resumes pending send batches (checksums come from cache and are not recomputed). If the server still holds the old room (old connection not yet timed out) and reports the room code as taken, the client automatically switches to a new room code and continues instead of failing the whole batch. After a receiver rejects a file, the sender's retransmitted request for that same file is not shown again and does not block subsequent files.
- **Visible TURN fallback**: in any of `RelayRequested / RelayConnecting / RelayConnected`, the client immediately shows an amber banner, a top-bar `TURN 中继兜底` tag, a highlighted path card and `TURN 中继` markers in the history, together with the specific fallback reason.
- **Reliable file transfer**: 1150-byte UDP chunks, 128-chunk sliding window, per-chunk ACK, 280 ms retransmit timeout, BLAKE3 verification on the receiver. The receiver does **not preallocate the whole file**; it writes at chunk offsets and grows the file on demand (avoiding a full-file `set_len` on NTFS blocking receive and exceeding the offer timeout). Supports out-of-order arrival, duplicate suppression, cancellation and removal of partial files. Chunk state is stored in bitmaps (send ACK / receive marks), retransmit timestamps only use a 128-slot ring, and a single file may have up to `100,000,000` chunks (about 107 GiB).
- **Verify while receiving (segment digests + Merkle root)**: the sender reads the file once and computes both the whole-file BLAKE3 and digests for **every 1024 chunks (about 1.18 MB)**. `FileOffer` carries only the 32-byte Merkle root; segment digests are pulled by the receiver on demand (`SegmentDigestsRequest` / `SegmentDigests`, up to 12 digests per message so a single packet stays under the MTU). Once all data chunks of a segment are on disk, the receiver immediately hashes **that segment read back from disk** on a background thread and compares it, spreading verification across the transfer so the final chunk yields a verdict without a "read the whole file again after receiving" pause. A mismatching segment is repaired alone (`SegmentRepair`, up to 3 rounds) while all other verified segments are kept; after all segments pass, the Merkle root and file length are checked and the file is `fsync`ed. Segment fields are optional: older peers do not send them and the receiver falls back to whole-file verification; older receivers ignore the new fields and the sender never receives requests it could not have sent, so compatibility is bidirectional.
- **Multi-file batch sending**: the file picker supports multi-select (or `--auto-host a.bin b.bin c.bin`); the sender hashes and queues files one by one and reuses the same room and punched path; each file is confirmed / verified / archived independently, rejected files are skipped automatically, and failures or cancellation stop the remaining queue. The progress card shows "file x/y"; the receiver can accept or reject individually or click "Accept all" to accept the rest of the batch at once (`AcceptRest`). `FileOffer` carries optional `batch_index / batch_total` for compatibility with older peers.
- **Room stays open after a transfer; both sides can send in turn**: after a single or batch transfer completes, fails or is rejected, the client **does not leave the room automatically**. The room and UDP path stay until the program exits or the user clicks "Leave room" (the host leaving closes the room). Both sides in the same paired room can click "Select files" or "Continue sending files" on the transfer card again (`Command::HostBatch` reuses the current room without changing membership, no need to rejoin); the original receiver can also send to the original sender, swapping the sender and receiver roles while the room code stays the same.
- **Receive confirmation**: by default the user clicks "Accept and receive / Accept all / Reject" in the UI; `--auto-accept` accepts automatically (and accepts all files of a batch).
- **GPUI desktop UI**: bilingual Chinese / English interface (the `EN / 中文` button in the top bar switches instantly and remembers the choice); custom frameless title bar (embedded minimize / fullscreen toggle / close buttons, blank area drags the window, double-click maximizes / restores natively); 6-cell large room code with copy; NAT probe details; connection-phase timeline; live speed / ETA / progress bar; activity log; transfer history; download directory picker.
- **Fully editable text fields** (shared by the room code and signaling server address, `crates/client/src/text_field.rs`): click between any characters to place a blinking caret; mouse drag, double-click and `Shift+Arrow/Home/End` select text (highlighted); `←/→/Home/End` move, `Ctrl+←/→` move by word, `Backspace/Delete` (`Ctrl` deletes by word); `Ctrl+A` select all, `Ctrl+C/X/V` copy / cut / paste; long input scrolls horizontally to keep the caret visible; the room code is uppercased, filtered to valid characters and limited to 6 characters.
- **No console window**: on Windows the binary is built with the GUI subsystem (`windows_subsystem = "windows"`), so launching or double-clicking `udp-punch.exe` never opens a console window.
- **Configurable and remembered signaling server & download directory**: click "Change" on the "Signaling server" card in the sidebar and enter the address in the dialog, then "Save and connect"; click "Change" under "Receive settings / Download directory" to pick a directory (immediately sends `Command::SetDownloadDir` for the next received file and saves it to config). Both are written to `%APPDATA%\udp-punch\config.json` and used on the next launch.
- **Command-line automation options**: `--auto-host` / `--auto-join` / `--room` / `--force-relay` / `--auto-accept`, useful for demos and end-to-end verification.

---

## Architecture

```
┌──────────────────────── Client A (udp-punch / GPUI) ───────────────────────┐
│  GPUI UI (app.rs)    ← CoreEvent ──  punch-core engine (tokio thread)     │
│       │ Command ──▶  signaling WS client │ NAT probe │ punching │ transfer│
└───────────────────────────────┬───────────────┬────────────────────────────┘
        WebSocket signaling (TCP 9700)│          │UDP direct (P2P, after punching)
                                 ▼               ▼
┌──────────────────────── punchd (headless server) ──────────┐      ┌──────────────┐
│  /ws signaling: room pairing, candidate exchange, relay    │      │  Client B    │
│  NAT probe UDP: primary IP1:P1 / alt IP IP2:P1 / IP1:P2    │◀────▶│ (same engine)│
│  TURN relay UDP: RelayBind / RelayPeerReady / RelayData    │      └──────────────┘
└────────────────────────────────────────────────────────────┘
```

- **Signaling**: `ws://<host>:9700/ws`, JSON text frames (`ClientMsg` / `ServerMsg`). A room holds at most 2 nodes; the host leaving closes the room, and when a guest leaves the host keeps waiting for a new node.
- **NAT probing**: `UHPN` binary request / response. The primary probe yields the public mapping; `ReplyAltIp` / `ReplyAltPort` are answered by alternate sockets to determine filtering behavior; a `Direct` request to `alt_both` compares whether the mapping changes to determine mapping behavior. **Filtering is tested before mapping** so address-dependent filtering is not opened prematurely.
- **Data plane UHP1**: 32-byte fixed header `magic(4) | kind(1) | flags(1) | rsvd(2) | session(8) | token(8) | from(8)`, all big-endian. `session` + `token` are generated randomly by the signaling server at pairing time and given to both sides to authenticate direct and relayed packets.
- **TURN relay**: the server allocates an independent `relay_session_id` / `relay_token` and UDP address per room; both sides periodically send `RelayBind`, the relay records each public endpoint, and once both are bound it sends `RelayPeerReady` to both. Every subsequent packet wraps the complete inner UHP1 packet in a relay header for forwarding, so neither client nor server has to change the transport state machine.
- **File transfer**: `FileOffer → FileAccept/FileReject → Data/DataAck* → TransferResult → TransferAck`; control messages are retransmitted on timeout; the sender computes BLAKE3 and the receiver verifies after writing to disk, deleting the file and reporting failure on mismatch. The sender's timeout for the verification result adapts to file size (20 s base + roughly 50 MB/s verification allowance).
- **Segment verification (verify while receiving)**: `FileOffer` additionally carries `segment_chunks / segment_count / segment_root` (Merkle root). The sender's `digest_file` reads the file once and computes both the whole-file digest and each segment digest; the receiver, once a segment is complete, hashes **that segment read back from disk** on a background thread and compares it with the expected digest fetched from the sender — because it reads what was written to disk, it still catches write-offset errors, bad blocks and third-party modifications, while spreading the read across the transfer. A mismatching segment triggers `SegmentRepair` for that segment only; more than 3 rounds fails the transfer. After all segments pass, the Merkle root and file length are checked and `fsync` is called before reporting success. The sender adds `SendStage::Repairing` to resend only the named segments. All three fields are optional; when absent the receiver falls back to whole-file `update_mmap_rayon` verification after receiving.
- **Batch sending**: `Command::HostBatch { paths }` keeps a pending queue in the engine (up to 256 files) and continues with the next file on the same room / connection after the current one completes (or is rejected); `TransferSnapshot.batch_index / batch_total` lets the UI show the queue position; `Command::AcceptRest` lets the receiver auto-accept the remaining files of the batch. The protocol still performs a handshake and verification per file, so a single file failure / cancellation never contaminates completed files.

---

## NAT Compatibility Matrix

Rows = local NAT, columns = peer NAT; **Direct** means UDP hole punching (preferred), **TURN** means automatic relay fallback.

| Local \ Peer | Full Cone | Restricted Cone | Port-Restricted Cone | Symmetric |
|---|---|---|---|---|
| **Full Cone** | Direct | Direct | Direct | Direct (latch peer source address) |
| **Restricted Cone** | Direct | Direct | Direct | **TURN** (Symmetric × Restricted) |
| **Port-Restricted Cone** | Direct | Direct | Direct | **TURN** (Symmetric × Restricted) |
| **Symmetric** | Direct (latch peer source address) | **TURN** (Symmetric × Restricted) | **TURN** (Symmetric × Restricted) | **TURN** (Symmetric × Symmetric) |

**Why can Symmetric × Full Cone connect directly?**
The symmetric side sends to the full-cone side's public mapped address; the full-cone side does not restrict sources, so upon receiving a valid Punch it latches the source address as the peer's real mapping and replies with `PunchAck`. Once the symmetric side receives the confirmation, both sides can communicate. Other combinations involving symmetric NATs cannot predict the peer's mapped port reliably, so they go straight to the relay instead of wasting time punching.

**About `--alt-ip`**: telling Full Cone from Restricted Cone requires the probe server to own **two IPs** (both on port P1). With a single-IP deployment, Full Cone is conservatively classified as Restricted Cone (this does not affect direct connections with other endpoint-independent-mapping NATs, but pairing with a symmetric NAT uses TURN instead of latching). Local demos use `127.0.0.1` + `--alt-ip 127.0.0.2` by default, requiring no extra network interface.

### How TURN fallback appears in the UI

When triggered, the following update together:

1. **Top banner** (most prominent): amber card titled `正在启用 TURN 中继兜底` / `已启用 TURN 中继兜底`, with the reason and relay address in the subtitle.
2. **Top-bar tag**: `TURN 中继兜底`.
3. **"Transfer path" stat card**: changes from `— / P2P 直连` to `TURN 协商中 / TURN 中继` and turns amber.
4. **Room card**: the path badge shows `TURN 中继` or the current negotiation phase; the **activity log** records `TURN 兜底触发…` and `TURN 中继兜底已生效…`.
5. **Transfer history**: the path column records `TURN 中继`.

Fallback reason texts:

| Enum | UI text |
|---|---|
| `SymmetricSymmetric` | 双方均为对称型 NAT，映射端口无法预测 |
| `SymmetricRestricted` | 对称型 NAT 与限制型 NAT 无法直接打洞 |
| `PunchTimeout` | 直连打洞超时，自动切换 TURN 中继 |
| `PeerFallback` | 对端已切换至 TURN 中继，本端同步切换 |
| `Forced` | 已按配置强制使用 TURN 中继（`--force-relay`） |

---

## Building

Requirements: stable Rust (edition 2024, verified on `rustc 1.99.1 x86_64-pc-windows-msvc`); on Windows you need the MSVC build tools; the first build of the GPUI dependencies takes a while (about 15–20 minutes).

```bash
cargo build --release -p punch-server -p udp-punch-client -p udp-punch-tui
# Artifacts:
#   target/release/punchd.exe          server (headless)
#   target/release/udp-punch.exe       GPUI client
#   target/release/udp-punch-tui.exe   terminal TUI client
```

> **Crates mirror**: the repo's `.cargo/config.toml` uses the Tsinghua TUNA sparse index (it does not modify the global `~/.cargo/config.toml`).
>
> **GPUI stable-Rust compatibility**: two spots in the `gpui 0.3.0` release use standard-library APIs that were unstable at the time (`trim_prefix(char)` in `gpui-macros` and `std::mem::DropGuard` in `gpui`). The repo applies minimal equivalent replacements via `[patch.crates-io]` pointing at `vendor/gpui` and `vendor/gpui-macros`, so **no nightly toolchain is required**. Once upstream fixes these, the two vendor directories and the patch can be removed.

---

## Usage

### 1. Start the server (headless)

Local demo (listens on `127.0.0.1` by default; probe primary port 9700, alternate port 9701, relay 9710, alternate IP `127.0.0.2`):

```bash
target/release/punchd.exe
```

Public / cloud server example (open TCP 9700 and UDP 9700/9701/9710):

```bash
# Single public IP: omit --alt-ip; Full Cone is conservatively classified as Restricted
punchd --host 0.0.0.0 --advertise <public-ip> --signaling-port 9700 --stun-port 9700 --stun-alt-port 9701 --relay-port 9710

# Two public IPs (full Full-Cone detection): host binds the primary IP, alt-ip the second IP
punchd --host <IP1> --advertise <IP1> --alt-ip <IP2>
```

| Server option | Default | Description |
|---|---|---|
| `--host` | `127.0.0.1` | Bind IP; use `0.0.0.0` or a LAN interface IP for external access |
| `--advertise` | Same as `host` (auto-detects the local IP when wildcard) | Reachable IP advertised to clients |
| `--signaling-port` | `9700` | Signaling WebSocket port (TCP) |
| `--stun-port` | `9700` | NAT probe primary port (UDP) |
| `--stun-alt-port` | `9701` | NAT probe alternate port (UDP) |
| `--relay-port` | `9710` | TURN relay port (UDP) |
| `--alt-ip` | `127.0.0.2` when `host` is loopback, otherwise disabled | Second IP used to distinguish Full Cone from Restricted; set explicitly in public deployments |
| `--no-alt-ip` | Off | Force-disable the alternate IP (alternate-port probing only; Full Cone is conservatively classified as Restricted) |

### 2. Start the client (GPUI UI)

```bash
target/release/udp-punch.exe --server ws://127.0.0.1:9700/ws --name NodeA
```

Workflow:
1. On launch the client connects to the signaling server and completes NAT probing; the sidebar and the "NAT type" card show the result.
2. **Sender**: click "Select files" under "Quick start" and choose one or more files in the dialog → the room card shows a 6-character room code (one-click copy).
3. **Receiver**: click "Receive file · Join room" under "Quick start" to focus the input (or click the input directly), type / paste the room code and press Enter or click "Join room".
4. Both sides exchange candidates and punch automatically; the progress card shows path, progress, speed and ETA. If TURN relay is triggered, the amber banner appears at the top immediately.
5. In the "File transfer" card the receiver clicks "Accept and receive" or "Reject"; for a batch, "Accept all" accepts the remaining files at once. Each completed file is saved to the "Download directory", recorded in "Transfer history" after BLAKE3 verification passes, and the next file starts automatically. Both sides stay in the same room after the transfer: click "Continue sending files" or "Select files" to send again directly (no need to recreate / rejoin), and the receiver can also send back to the original sender, until "Leave room" is clicked or the program exits.

### Signaling server configuration (changed in the UI and remembered)

1. Click **"Change"** at the top-right of the "Signaling server" card in the sidebar and edit the address in the dialog.
2. Enter an address such as `example.com:9700`, `ws://example.com:9700/ws` or `wss://example.com/punch`:
   - `host:port` is expanded to `ws://host:port/ws`;
   - `http://` / `https://` are converted to `ws://` / `wss://`;
   - an empty path or `/` gets `/ws` appended.
3. Click **"Save and connect"** (or press `Enter`): the address is saved to the config file and the client immediately reconnects; press `Esc` or "Cancel" to discard changes.
4. Config file location: `%APPDATA%\udp-punch\config.json` on Windows, `~/.config/udp-punch/config.json` on other systems; the `UDP_PUNCH_CONFIG_DIR` environment variable overrides the directory. Missing or corrupt config falls back to defaults without preventing startup.

Precedence: `--server` (this run only) > config saved from the UI > default `ws://127.0.0.1:9700/ws`.

The download directory follows the same rule: `--download-dir` (this run only) > config saved from the UI > default `<cwd>/received`. Every change in the UI both updates the running engine and persists to `config.json` (saving server settings keeps the chosen directory as well).

Client options:

| Option | Default | Description |
|---|---|---|
| `--server` | Last saved address (`ws://127.0.0.1:9700/ws` on first launch) | This run only; supports `ws://` / `wss://`; reads local config when omitted |
| `--name` | `节点` | Node name; a 4-character random suffix is appended after connecting |
| `--download-dir` | `./received` | Download directory (can also be changed in the UI at any time) |
| `--auto-host <file>...` | — | After connecting, create a room and send these files in order (multiple files separated by spaces) |
| `--auto-join <room>` | — | After connecting, join the given room automatically |
| `--room <room>` | Random | Used with `--auto-host`: the 6-character room code to create |
| `--auto-accept` | Off | Automatically accept incoming file requests |
| `--force-relay` | Off | Skip punching and force the TURN relay (for verifying the fallback path or networks where direct UDP is blocked) |
| `--lang <zh\|en>` | Last saved language (default `zh`) | UI language: Chinese or English; applies to both GPUI and TUI UIs, engine logs and error messages |

Automation / demo example:

```bash
# Terminal 1
target/release/punchd.exe
# Terminal 2: create room ABCD23 and send big.bin, notes.pdf in order (any number of files)
target/release/udp-punch.exe --name sender --auto-host .\big.bin .\notes.pdf --room ABCD23
# Terminal 3: join automatically, accept automatically and save to .\dl
target/release/udp-punch.exe --name receiver --auto-join ABCD23 --auto-accept --download-dir .\dl
# Forced TURN fallback demo: add --force-relay to either or both ends
```

### 3. Terminal TUI client (`udp-punch-tui`)

```bash
target/release/udp-punch-tui.exe --server ws://127.0.0.1:9700/ws --name NodeA
```

Command-line options are identical to the GPUI client (`--server` / `--name` / `--download-dir` / `--auto-host` / `--auto-join` / `--room` / `--force-relay` / `--auto-accept` / `--lang`) and it reads and writes the same `config.json`. The interface is a Ratatui dark dashboard (works in terminals as small as 80×25):

- **Top bar**: app name, node name, signaling address, and status badges on the right (signaling connected / connecting / disconnected, P2P direct / TURN relay, TURN fallback).
- **TURN fallback banner**: an amber banner appears as soon as the relay phase starts, showing the reason and relay address, matching the GPUI client.
- **Four stat cards**: connection status, NAT type, transfer path, download directory.
- **Left side**: room card (role, status, 6-cell large room code, peer NAT / address, connection phase) and file transfer card (state badge, direction and file name, batch index, progress bar, speed / ETA, receive confirmation prompt, save path).
- **Right side**: transfer history (recent completed / failed files) and activity log (scroll with arrow keys, `End` returns to the tail).
- **Bottom**: key hints and transient toast; all input (room code, file paths, server address, download directory) is handled in centered modal dialogs that support pasting (including non-ASCII paths) and `Ctrl+U` to clear.

| Key | Action |
|---|---|
| `h` | Enter file path(s) (space-separated, quote paths containing spaces) to create a room and send; can also send again in a paired room |
| `j` | Enter a 6-character room code to join (auto-uppercased, invalid characters filtered) |
| `a` / `A` / `r` | Accept the current file request / accept all remaining files of the batch / reject |
| `c` | Cancel the current transfer |
| `l` | Leave the room (the host leaving closes the room) |
| `e` | Change the signaling server address (saved to config and reconnects immediately) |
| `d` | Change the download directory (saved to config and used for future incoming files) |
| `R` | Reconnect to the signaling server |
| `g` | Switch UI language (中文 / English, saved to config and remembered) |
| `↑` / `↓` / `PgUp` / `PgDn` / `Home` / `End` | Scroll the activity log (`End` returns to the tail) |
| `q` / `Ctrl+C` | Quit (in a modal: `Esc` cancels, `Enter` confirms) |

---

## Testing

```bash
# Protocol / utility unit tests + NAT matrix end-to-end tests (23 cases + 1 manual real-link case)
cargo test -p punch-proto -p punch-core

# TUI client unit tests + end-to-end test (real punchd, real UDP, TestBackend rendering, manual 'a' accept)
cargo test -p udp-punch-tui

# Real-link idle keepalive check against a deployed signaling server (idles 420 s by default, then joins and transfers)
PUNCH_REAL_SERVER=ws://example.com:9700/ws cargo test -p punch-core --test nat_matrix signaling_survives_idle_against_real_server -- --ignored --nocapture

# NAT matrix only (real server + real engine + software NAT emulator, 23 cases)
cargo test -p punch-core --test nat_matrix -- --test-threads=3
```

`crates/client-core/tests/nat_matrix.rs` uses a **software NAT emulator**: real UDP datagrams from each client engine are handed to the emulated NAT via `UdpIo::Channel`, and the emulator forwards them over real loopback UDP sockets according to these rules:

- Full Cone: one mapping, endpoint-independent filtering
- Restricted Cone: one mapping, only IPs already contacted are allowed
- Port-Restricted Cone: one mapping, only IP:port endpoints already contacted are allowed
- Symmetric: a separate external port per destination, filtered by IP:port

Coverage:

- All 25 end-to-end tests pass: the 12-cell NAT combination matrix (8 direct: `FC×FC`, `FC×RC`, `FC×PRC`, `FC×SYM`, `SYM×FC`, `RC×RC`, `RC×PRC`, `PRC×PRC`; 4 TURN: `SYM×RC`, `PRC×SYM`, `SYM×SYM` and `--force-relay` with `FC×FC`, all asserting the fallback reason and phase events), direct transfer over real UDP sockets, manual accept / reject flows, relay rejecting forged sessions, and 2 multi-file batch tests (auto-accept 3 files including an empty file; reject the 1st then "Accept all" the remaining 2). For large files there are 4 more cases: checksum computation does not block room creation, signaling stays alive while hashing, a peer that connected before hashing finished still receives the offer, and automatic room-code change when the code is taken. Segment verification adds 2 cases: a 3.5 MB file verified in 3 segments while receiving, asserting the verdict came from the segment path; corrupting the first byte of segment 1 on the receiver via `EngineConfig::corrupt_segment`, asserting the receiver requests repair, the sender resends only that segment, and the final file matches the source byte for byte. Two more cases: `Command::SetDownloadDir` mid-transfer still saves to the new directory; after the first transfer the original receiver sends back and the original sender sends again in the same room, asserting neither side ever sees `RoomStatus::None` and the room code is unchanged.
- Every case verifies: NAT classification, selected path (direct cases assert no relay phase was ever entered), byte-exact file content, BLAKE3 verification, completion snapshot and history events.
- The matrix tests exposed and fixed three real bugs: `recv_from` returning `WSAECONNRESET` after sending to a closed UDP port must be ignored; the receiver's verification result can arrive before the sender's last ACK tick, so results must be accepted early; losing the trailing `DataAck` under relay packet loss made the receiver ignore duplicate chunks after verification while the sender waited forever for ACKs — now the sender completes as soon as it receives a valid `TransferResult` for the current transfer, and the receiver re-sends `DataAck` for late duplicate chunks in `ResultPending/Done`.

---

## Project Structure

```
udp-hole-sender/
├─ Cargo.toml                  workspace + gpui vendor patch
├─ .cargo/config.toml          TUNA sparse index
├─ crates/
│  ├─ proto/                   shared protocol: NAT types, probe packets, UHP1 packets, signaling JSON
│  ├─ server/                  punchd: /ws signaling + NAT probing + TURN relay
│  ├─ client-core/             engine: signaling client, NAT probe, punching/fallback, reliable transfer, i18n, persisted config (config.rs)
│  │  └─ tests/nat_matrix.rs   software NAT emulator + 20 end-to-end cases (+1 manual case against a deployed server)
│  ├─ client/                  udp-punch: GPUI UI (app.rs state & rendering, theme.rs palette)
│  └─ tui/                     udp-punch-tui: terminal TUI (app.rs state/keys, ui.rs Ratatui rendering, input.rs text field)
│     └─ tests/tui_e2e.rs      real punchd + real UDP sockets driving two TuiApps, key-press accept, transfer & rendering checks
├─ vendor/
│  ├─ gpui/                    gpui 0.3.0 (only DropGuard replaced, Apache-2.0)
│  └─ gpui-macros/             gpui-macros 0.3.0 (only trim_prefix(char) replaced, Apache-2.0)
├─ README.md                   Chinese (default)
└─ README.en.md                English
```

---

## Known Limitations & Security Notes

- **IPv4 only / single UDP socket**; IPv6 and multi-homed multipath are not implemented. Local candidates include the primary egress IPv4 address and loopback.
- **No end-to-end encryption or authentication**: room codes are 6 characters (about 1 billion combinations), and packets are authenticated with random `session/token` after pairing, but payloads are not encrypted and the relay server can see plaintext. Use only on trusted networks or layer a VPN/TLS on top; do not send sensitive data over the public Internet.
- **Port prediction** for symmetric NATs is not implemented (by design they go straight to TURN for reliability and to avoid pointless waiting).
- `WSS` clients have rustls root certificates enabled; local examples use `ws://`. The server itself only offers plain HTTP/WS; put it behind a TLS reverse proxy in production (allowing WebSocket upgrades).
- Rooms and relay sessions live only in server memory and are lost on restart; no multi-instance / horizontal scaling; relay sessions expire after 90 seconds of inactivity.
- Currently verified on real hardware only on Windows 11 + MSVC; GPUI supports macOS/Linux but has not been tested in this project. UI fonts prefer `Microsoft YaHei UI` / `Consolas` and fall back automatically on other systems.
- The receiver asks for confirmation by default; `--auto-accept` unconditionally accepts files from any peer that joins the room, so use it only in trusted rooms.
- **Segment verification still trusts disk content**: each segment is "written to disk, read back and hashed", so write-offset errors, bad blocks and third-party modifications are all caught; what it saves is the single full-file read after receiving, not the on-disk verification itself. The cost is an extra ~1.18 MB read-back per segment (usually served from the page cache right after writing).
- **Segment digests come from the sender**: the digest list and Merkle root both come from the peer, so segment verification, like whole-file verification, **cannot defend against a malicious peer** (which could forge data and digests together). It only protects against accidental corruption in transit and storage.
