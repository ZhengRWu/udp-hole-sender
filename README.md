# UDP 打洞文件传输（Rust + GPUI）

一个用 Rust 编写的点对点文件传输程序：**无界面信令/TURN 服务器 `punchd`** + **GPUI 暗色仪表盘客户端 `udp-punch`**。
客户端先用 STUN 式探测识别本机 NAT 类型，再通过信令服务器交换候选地址，优先 **UDP 打洞直连**；遇到无法直连的 NAT 组合或打洞超时时，自动回退到 **TURN 风格 UDP 中继**，并在客户端界面中显著提示。

界面风格参考了给定的数据库管理工具截图：近黑底色、炭灰卡片、1px 细边框、青绿/蓝/琥珀点缀、左侧树状侧栏 + 顶部统计卡 + 快速开始 + 房间操作 + 传输进度 + 日志 + 历史记录。

## 界面预览

以下截图均由真实运行的 `punchd` + 两个 `udp-punch` 窗口（12–30 MB 文件，本机回环、真实 UDP 套接字）捕获；TURN 截图使用 `--force-relay` 强制触发兜底，便于稳定复现（自动回退由端到端测试覆盖）。

| P2P 直连 · 房主等待确认 | P2P 直连 · 接收方确认请求 | TURN 中继兜底 · 接收中 |
|---|---|---|
| ![](docs/screenshots/01-direct-host.png) | ![](docs/screenshots/02-direct-guest-offer.png) | ![](docs/screenshots/04-turn-fallback.png) |

P2P 直连下接收完成（BLAKE3 校验通过、记录归档）的界面：

![P2P 直连接收完成](docs/screenshots/03-direct-guest-completed.png)

TURN 兜底生效时，顶部琥珀色横幅、顶栏标签、「传输路径」卡片（`TURN 中继`）、房间卡片徽标与传输记录会同时给出提示；下图是同一场景传输完成后的接收端界面：

![TURN 中继兜底完成](docs/screenshots/05-turn-completed.png)

---

## 功能特性

- **信令服务器（无 UI）**：WebSocket `/ws` 房间配对、候选地址转发、TURN 会话分配；进程内同时提供 NAT 探测与 UDP 中继。
- **NAT 探测与分类**：同一 UDP 套接字上完成 STUN 式探测，支持 **全锥型（Full Cone）/ 限制型（Restricted Cone）/ 端口限制型（Port-Restricted Cone）/ 对称型（Symmetric）**。信令握手前完成探测并显示在客户端。
- **NAT 组合适配**：见下方矩阵。对称型 × 全锥型时通过「源地址锁存」实现直连；对称型 × 限制型/端口限制型/对称型时直接走 TURN 中继。
- **打洞前刷新 NAT 映射**：房间配对成功、交换候选地址之前，会用同一 UDP 套接字向服务器主探测端口发一次 STUN 请求刷新公网映射并更新 `public_addr`；避免客户端启动后长时间空闲导致 NAT 端口映射过期（常见 30–120 秒），后续打洞仍瞄准旧的外部端口而失败（在双方端口限制型 NAT 下尤其常见）。
- **信令长连接保活**：房主等待对端、计算大文件校验和期间，信令 WebSocket 完全空闲，云网关/NAT 会静默丢弃空闲连接，表现为「校验完成后创建房间」时报 `os error 10054`。现在客户端每 15 秒发送 WebSocket 协议层 Ping（任何版本的服务器都会自动回应，包括未升级的旧版 `punchd`），连续 50 秒收不到回应才判定断线；校验和始终在后台线程计算，不阻塞信令收发。对端若在校验完成前就已加入并打洞成功，校验完成后会立即补发文件请求。
- **断线自动恢复**：信令断开后按 0.5–10 秒退避自动重连，待发送的文件批次自动恢复（校验和走缓存，不重复计算）；若服务器仍保留着旧房间（旧连接尚未超时）导致「房间码已被占用」，自动换一个新房间码继续，而不是让整批发送失败。接收端拒绝某个文件后，发送端仍在重传的同一文件请求不会再次弹出，也不会阻塞后续文件。
- **TURN 兜底可见**：进入 `RelayRequested / RelayConnecting / RelayConnected` 的任意阶段，客户端立即显示琥珀色横幅、顶栏 `TURN 中继兜底` 标签、路径卡片高亮及历史记录中的 `TURN 中继` 标记，并给出具体回退原因。
- **可靠文件传输**：1150 字节 UDP 分块、128 块滑动窗口、逐块 ACK、280 ms 超时重传、接收端 BLAKE3 校验；接收端创建文件后**不做整文件预分配**，按分块偏移写入并按需增长（避免大文件在 NTFS 上 `set_len` 整文件扩展阻塞收包、拖过 offer 超时），支持乱序到达、重复包去重、取消与删除半成品。分块状态使用位图（发送 ACK / 接收标记），重传时间戳只保留 128 槽窗口环，单文件最多 `100,000,000` 块（约 107 GiB）。
- **边收边校验（分段摘要 + Merkle 根）**：发送端单遍读文件，同时算出整文件 BLAKE3 与**每 1024 块（约 1.18 MB）一段**的摘要，`FileOffer` 只带 32 字节的 Merkle 根，各段摘要由接收端按需拉取（`SegmentDigestsRequest` / `SegmentDigests`，每条最多 12 个摘要，保证单包不超 MTU）。接收端在某段数据块全部落盘后立即在后台线程把**这一段从磁盘读回来**哈希并比对，因此校验成本摊在整个传输过程中，末块到达即可出结论，不再有「收完再整文件回读一遍」的停顿。某段不一致时只请求重传该段（`SegmentRepair`，最多 3 轮），其余已校验的分段全部保留；全部通过后再核对 Merkle 根、文件长度并 `fsync`。分段信息是可选字段：旧版对端不会发送，接收端自动回退为整文件校验；旧版接收端会忽略新字段，发送端也不会收到它不可能发出的请求，双向兼容。
- **多文件批量发送**：文件选择框支持多选（或 `--auto-host a.bin b.bin c.bin`）；发送端逐个哈希并自动排队发送，同一房间与打洞链路上复用连接；每个文件独立确认/校验/归档，被拒绝的文件自动跳过到下一个，失败或取消则停止剩余队列。进度卡显示「第 x/y 个文件」，接收方可逐个接受/拒绝，也可点「全部接受」一次性接收同批剩余文件（`AcceptRest`）；`FileOffer` 携带可选 `batch_index / batch_total`，兼容旧版对端。
- **接收确认**：默认由用户在界面点击「接受并接收 / 全部接受 / 拒绝」，也可用 `--auto-accept` 自动接收（批量场景会自动接收全部文件）。
- **GPUI 桌面界面**：中文界面；自定义无边框标题栏（嵌入最小化 / 全屏切换 / 关闭按钮，标题栏空白区域可拖动、双击原生最大化/还原）；房间码 6 格大字展示与复制；NAT 探测详情；连接阶段时间线；实时速率/ETA/进度条；活动日志；传输记录；接收目录选择。
- **可完整编辑的输入框**（房间码与信令服务器地址共用，`crates/client/src/text_field.rs`）：点击任意字符之间定位闪烁光标；鼠标拖拽、双击、`Shift+方向键/Home/End` 选择文本（高亮显示）；`←/→/Home/End` 移动、`Ctrl+←/→` 按词移动、`Backspace/Delete`（`Ctrl` 按词删除）；`Ctrl+A` 全选、`Ctrl+C/X/V` 复制/剪切/粘贴；输入超出宽度时自动横向滚动并保持光标可见；房间码自动转大写、过滤非法字符并限 6 位。
- **无命令行黑框**：Windows 下以 GUI 子系统（`windows_subsystem = "windows"`）编译，双击或启动 `udp-punch.exe` 不会弹出控制台窗口。
- **信令服务器地址可配置并记忆**：点击左侧「信令服务器」卡片上的「更改」，在弹窗中输入地址并「保存并连接」；地址会写入 `%APPDATA%\udp-punch\config.json`，下次启动自动使用。
- **命令行自动化参数**：`--auto-host` / `--auto-join` / `--room` / `--force-relay` / `--auto-accept`，便于演示与端到端验证。

---

## 架构

```
┌──────────────────────── 客户端 A (udp-punch / GPUI) ───────────────────────┐
│  GPUI 界面 (app.rs)  ← CoreEvent ──  punch-core 引擎 (tokio 线程)          │
│       │ Command ──▶  信令WS客户端 │ NAT探测 │ 打洞状态机 │ 传输/重传/校验   │
└───────────────────────────────┬───────────────┬────────────────────────────┘
        WebSocket 信令 (TCP 9700)│               │UDP 直连（P2P，打洞后）
                                 ▼               ▼
┌──────────────────────── punchd（无界面服务器） ────────────┐      ┌──────────────┐
│  /ws 信令：房间配对、候选交换、中继分配                     │      │ 客户端 B     │
│  NAT 探测 UDP：主地址 IP1:P1 / 备IP IP2:P1 / 备端口 IP1:P2  │◀────▶│ (同样的引擎) │
│  TURN 中继 UDP：RelayBind / RelayPeerReady / RelayData 转发 │      └──────────────┘
└─────────────────────────────────────────────────────────────┘
```

- **信令**：`ws://<host>:9700/ws`，JSON 文本帧（`ClientMsg` / `ServerMsg`）。房间最多 2 个节点；房主离开即关闭房间，访客离开后房主继续等待新节点。
- **NAT 探测**：`UHPN` 二进制请求/响应。主探测得到公网映射；`ReplyAltIp` / `ReplyAltPort` 由备用套接字回包以判断过滤行为；向 `alt_both` 发 `Direct` 请求比较映射是否变化，判断映射行为。**过滤测试先于映射测试**，避免地址相关过滤被提前打开。
- **数据面 UHP1**：32 字节固定头 `magic(4) | kind(1) | flags(1) | rsvd(2) | session(8) | token(8) | from(8)`，全部大端。`session` + `token` 由信令服务器配对时随机生成，发给双方用于认证直连与中继数据包。
- **TURN 中继**：服务器为房间分配独立的 `relay_session_id` / `relay_token` 和 UDP 地址；双方周期发送 `RelayBind`，中继记录各自公网端点，双方都绑定后互发 `RelayPeerReady`。之后每个数据包用中继头包裹完整内层 UHP1 包转发，客户端与服务器都不需要改传输层状态机。
- **文件传输**：`FileOffer → FileAccept/FileReject → Data/DataAck* → TransferResult → TransferAck`；控制消息超时重发；发送端 BLAKE3 哈希，接收端落盘后校验，不一致则删除文件并回报失败。发送端等待校验结果的超时按文件大小自适应（20 秒基础 + 约 50 MB/s 的校验余量）。
- **分段校验（边收边验）**：`FileOffer` 额外携带 `segment_chunks / segment_count / segment_root`（Merkle 根）。发送端 `digest_file` 单遍读文件，同时算出整文件摘要和每段摘要；接收端每收满一段就在后台线程把该段**从磁盘读回**哈希，与拉取到的期望摘要比对——读的是落盘内容，因此仍然能发现写盘偏移错误、坏块、第三方进程改动等问题，只是把这遍读摊到了传输过程中。摘要不一致时只重传该段（`SegmentRepair`），累计超过 3 轮直接判失败；全部通过后核对 Merkle 根与文件长度，并 `fsync` 后才回报成功。发送端对应新增 `SendStage::Repairing`，只重发被点名的分段。三项字段都是可选的，缺省即回退到「收完后整文件 `update_mmap_rayon` 校验」。
- **批量发送**：`Command::HostBatch { paths }` 在引擎中维护待发送队列（上限 256 个文件），当前文件完成（或对方拒绝）后在同一房间/连接上继续发送下一个；`TransferSnapshot.batch_index / batch_total` 供界面显示队列位置；`Command::AcceptRest` 让接收方自动接受当前批次剩余文件。协议仍逐个文件握手与校验，因此单文件失败/取消互不污染已完成的文件。

---

## NAT 适配矩阵

行 = 本端 NAT，列 = 对端 NAT；**直连** 表示 UDP 打洞（优先），**TURN** 表示自动使用中继兜底。

| 本端 \ 对端 | 全锥型 Full Cone | 限制型 Restricted | 端口限制型 Port-Restricted | 对称型 Symmetric |
|---|---|---|---|---|
| **全锥型** | 直连 | 直连 | 直连 | 直连（锁存对端源地址） |
| **限制型** | 直连 | 直连 | 直连 | **TURN**（对称型 × 限制型） |
| **端口限制型** | 直连 | 直连 | 直连 | **TURN**（对称型 × 限制型） |
| **对称型** | 直连（锁存对端源地址） | **TURN**（对称型 × 限制型） | **TURN**（对称型 × 限制型） | **TURN**（对称型 × 对称型） |

**对称型 × 全锥型为什么能直连？**
对称型一侧发往全锥型的公网映射地址；全锥型不限制来源，收到合法 Punch 后把来源地址记为对端真实映射（latch）并回复 `PunchAck`，对称型收到确认后双方即可互通。其余涉及对称型的组合无法预测对端映射端口，端口预测不可靠，因此直接走中继，不浪费打洞时间。

**关于 `--alt-ip`**：区分全锥型与限制型需要探测服务器拥有**两个 IP**（同为端口 P1）。单 IP 部署时全锥型会被保守判定为限制型（不影响它与其他端点无关映射 NAT 的直连；但与对称型配对时会走 TURN 而不是锁存直连）。本地默认使用 `127.0.0.1` + `--alt-ip 127.0.0.2`，无需额外网卡。

### TURN 兜底在界面上的呈现

触发后以下位置同时更新：

1. **顶部横幅**（最醒目）：琥珀色卡片，标题 `正在启用 TURN 中继兜底` / `已启用 TURN 中继兜底`，副标题显示原因与中继地址。
2. **顶栏标签**：`TURN 中继兜底`。
3. **统计卡「传输路径」**：由 `— / P2P 直连` 变为 `TURN 协商中 / TURN 中继`，卡片变为琥珀配色。
4. **房间卡片**：路径徽标显示 `TURN 中继` 或当前协商阶段；**活动日志**记录 `TURN 兜底触发…`、`TURN 中继兜底已生效…`。
5. **传输记录**：路径列记录 `TURN 中继`。

回退原因文案：

| 枚举 | 界面文案 |
|---|---|
| `SymmetricSymmetric` | 双方均为对称型 NAT，映射端口无法预测 |
| `SymmetricRestricted` | 对称型 NAT 与限制型 NAT 无法直接打洞 |
| `PunchTimeout` | 直连打洞超时，自动切换 TURN 中继 |
| `PeerFallback` | 对端已切换至 TURN 中继，本端同步切换 |
| `Forced` | 已按配置强制使用 TURN 中继（`--force-relay`） |

---

## 构建

环境要求：Rust 稳定版（edition 2024，已在 `rustc 1.99.1 x86_64-pc-windows-msvc` 验证）；Windows 需要 MSVC 生成工具；首次编译 GPUI 依赖较多（约 15–20 分钟）。

```bash
cargo build --release -p punch-server -p udp-punch-client
# 产物：
#   target/release/punchd.exe      服务器（无界面）
#   target/release/udp-punch.exe   GPUI 客户端
```

> **依赖镜像**：仓库内 `.cargo/config.toml` 使用清华 TUNA 稀疏索引（不修改全局 `~/.cargo/config.toml`）。
>
> **GPUI 稳定版适配**：`gpui 0.3.0` 发布物中有两处使用了当时尚未稳定的标准库接口（`gpui-macros` 的 `trim_prefix(char)` 与 `gpui` 的 `std::mem::DropGuard`）。仓库通过 `[patch.crates-io]` 指向 `vendor/gpui`、`vendor/gpui-macros` 做了最小等价替换，因此**无需 nightly** 即可在稳定版 Rust 上编译。上游后续版本修复后可移除这两个 vendor 目录与 patch。

---

## 运行

### 1. 启动服务器（无 UI）

本地演示（默认监听 `127.0.0.1`，探测主端口 9700、备用端口 9701、中继 9710、备用 IP `127.0.0.2`）：

```bash
target/release/punchd.exe
```

公网/云服务器部署示例（放行 TCP 9700、UDP 9700/9701/9710）：

```bash
# 单公网 IP：--alt-ip 省略，全锥型会被保守判为限制型
punchd --host 0.0.0.0 --advertise <公网IP> --signaling-port 9700 --stun-port 9700 --stun-alt-port 9701 --relay-port 9710

# 双公网 IP（可完整区分全锥型）：host 绑定主 IP，alt-ip 绑定第二 IP
punchd --host <IP1> --advertise <IP1> --alt-ip <IP2>
```

| 服务器参数 | 默认值 | 说明 |
|---|---|---|
| `--host` | `127.0.0.1` | 绑定 IP；对外可用 `0.0.0.0` 或内网网卡 IP |
| `--advertise` | 同 `host`（通配时自动探测本机 IP） | 通告给客户端的可达 IP |
| `--signaling-port` | `9700` | 信令 WebSocket 端口（TCP） |
| `--stun-port` | `9700` | NAT 探测主端口（UDP） |
| `--stun-alt-port` | `9701` | NAT 探测备用端口（UDP） |
| `--relay-port` | `9710` | TURN 中继端口（UDP） |
| `--alt-ip` | `host` 为回环地址时默认 `127.0.0.2`，否则不启用 | 第二个 IP，用于区分全锥型/限制型；公网部署建议显式指定 |
| `--no-alt-ip` | 关闭 | 强制不启用备用 IP（仅用备用端口探测，全锥型会保守判为限制型） |

### 2. 启动客户端（GPUI 界面）

```bash
target/release/udp-punch.exe --server ws://127.0.0.1:9700/ws --name 节点A
```

操作流程：
1. 启动后客户端自动连接信令服务器并完成 NAT 探测，左侧栏与「NAT 类型」卡片显示结果。
2. **发送方**：在「快速开始」点击「选择文件」在对话框中选择一个或多个文件 → 房间卡片显示 6 位房间码（可一键复制）。
3. **接收方**：在「快速开始」点击「接收文件 · 加入房间」聚焦输入框（或直接点击右侧输入框），输入/粘贴房间码后回车或点击「加入房间」。
4. 双方自动交换候选地址并打洞；进度卡片显示路径、进度、速率与剩余时间。若触发 TURN 中继，顶部立即出现琥珀色横幅。
5. 接收方在「文件传输」卡片中点击「接受并接收」或「拒绝」；批量传输时可点击「全部接受」自动接收同批剩余文件。每个文件完成后保存至「接收文件保存目录」，BLAKE3 校验通过后写入「传输记录」，随后自动进入下一个文件。

### 信令服务器配置（界面内修改并记住）

1. 点击左侧「信令服务器」卡片右上角的 **「更改」**，在弹窗中修改地址。
2. 输入地址，例如 `example.com:9700`、`ws://example.com:9700/ws` 或 `wss://example.com/punch`：
   - 只填 `主机:端口` 会自动补全为 `ws://主机:端口/ws`；
   - `http://` / `https://` 会分别转换为 `ws://` / `wss://`；
   - 路径为空或 `/` 时自动补 `/ws`。
3. 点击 **「保存并连接」**（或按 `Enter`）：地址写入配置文件并立即切换重连；按 `Esc` 或「取消」放弃修改。
4. 配置文件位置：Windows 为 `%APPDATA%\udp-punch\config.json`，其他系统为 `~/.config/udp-punch/config.json`；可用环境变量 `UDP_PUNCH_CONFIG_DIR` 覆盖目录。配置损坏或缺失时会自动回退到默认地址，不影响启动。

优先级：`--server`（仅本次运行）> 界面保存的配置 > 默认 `ws://127.0.0.1:9700/ws`。

客户端参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--server` | 上次保存的地址（首次为 `ws://127.0.0.1:9700/ws`） | 仅对本次启动生效；支持 `ws://` / `wss://`，不传则读取本地配置 |
| `--name` | `节点` | 节点名，连接后追加 4 位随机后缀 |
| `--download-dir` | `./received` | 接收目录（界面中也可随时更改） |
| `--auto-host <文件>...` | — | 连上信令后自动创建房间并按顺序发送这些文件（可一次传多个，空格分隔） |
| `--auto-join <房间码>` | — | 连上信令后自动加入房间 |
| `--room <房间码>` | 随机 | 与 `--auto-host` 搭配，指定创建房间的 6 位码 |
| `--auto-accept` | 关闭 | 自动接受收到的文件请求 |
| `--force-relay` | 关闭 | 跳过打洞，强制使用 TURN 中继（验证兜底链路/直连 UDP 被封锁的网络） |

自动化/演示示例：

```bash
# 终端 1
target/release/punchd.exe
# 终端 2：自动创建房间 ABCD23 并依次发送 big.bin、notes.pdf（可多个文件）
target/release/udp-punch.exe --name 发送端 --auto-host .\big.bin .\notes.pdf --room ABCD23
# 终端 3：自动加入、自动接收并保存到 .\dl
target/release/udp-punch.exe --name 接收端 --auto-join ABCD23 --auto-accept --download-dir .\dl
# 强制 TURN 兜底演示：任意一端或两端加 --force-relay
```

---

## 测试

```bash
# 协议/工具单元测试 + NAT 矩阵端到端测试（23 个用例 + 1 个需手动运行的真实链路用例）
cargo test -p punch-proto -p punch-core

# 对已部署的信令服务器做真实链路长连接验证（默认空闲 420 秒后再加入并传输）
PUNCH_REAL_SERVER=ws://example.com:9700/ws cargo test -p punch-core --test nat_matrix signaling_survives_idle_against_real_server -- --ignored --nocapture

# 仅 NAT 矩阵（真实服务器 + 真实引擎 + 软件 NAT 模拟器，23 个用例）
cargo test -p punch-core --test nat_matrix -- --test-threads=3
```

`crates/client-core/tests/nat_matrix.rs` 使用**软件 NAT 模拟器**：每个客户端引擎的真实 UDP 数据报经 `UdpIo::Channel` 交给模拟 NAT，模拟 NAT 用真实回环 UDP 套接字按以下规则转发：

- 全锥型：单一映射，端点无关过滤
- 限制型：单一映射，仅允许已通信过的 IP
- 端口限制型：单一映射，仅允许已通信过的 IP:端口
- 对称型：每个目标地址分配独立外部端口，按 IP:端口过滤

覆盖用例：

- 23 个端到端测试全部通过：12 组 NAT 组合矩阵（8 组直连：`FC×FC`、`FC×RC`、`FC×PRC`、`FC×SYM`、`SYM×FC`、`RC×RC`、`RC×PRC`、`PRC×PRC`；4 组 TURN：`SYM×RC`、`PRC×SYM`、`SYM×SYM` 以及 `--force-relay` 的 `FC×FC`，均断言回退原因与阶段事件）、真实 UDP 套接字直连传输、手动接受/拒绝流程、中继拒绝伪造会话，以及 2 个多文件批量测试（自动接收 3 个文件含空文件；拒绝第 1 个后「全部接受」剩余 2 个）。针对大文件场景另有 4 个用例：校验和计算不阻塞房间创建、校验期间信令不掉线、对端在校验完成前已连接成功仍能收到文件请求、房间码被占用时自动换码重试。分段校验另有 2 个用例：3.5 MB 文件按 3 段边收边校验并断言结论来自分段路径；通过 `EngineConfig::corrupt_segment` 在接收端人为破坏第 1 段的首字节，断言接收端请求重传、发送端只重传该段、最终文件字节与源文件完全一致。
- 每组用例都验证：NAT 分类结果、选定路径（直连用例断言从未进入任何中继阶段）、文件字节完全一致、BLAKE3 校验通过、完成快照与历史记录事件。
- 矩阵测试同时暴露并修复了三个真实问题：UDP 套接字发送到关闭端口后 `recv_from` 返回 `WSAECONNRESET` 需忽略；接收端校验结果可能早于发送端最后一个 ACK 的 tick，需要提前接受结果；中继丢包时尾部 `DataAck` 丢失会导致接收端已校验完成而忽略重复块、发送端永远等不齐 ACK — 现在发送端只要收到当前传输的合法 `TransferResult` 就直接完成，接收端在 `ResultPending/Done` 阶段也会对迟到重复块重发 `DataAck`。

---

## 项目结构

```
udp-hole-sender/
├─ Cargo.toml                  workspace + gpui vendor patch
├─ .cargo/config.toml          TUNA 稀疏索引
├─ crates/
│  ├─ proto/                   共享协议：NAT 类型、探测包、UHP1 数据包、信令 JSON
│  ├─ server/                  punchd：/ws 信令 + NAT 探测 + TURN 中继
│  ├─ client-core/             引擎：信令客户端、NAT 探测、打洞/回退状态机、可靠传输
│  │  └─ tests/nat_matrix.rs   软件 NAT 模拟器 + 20 个端到端用例（另含 1 个针对已部署服务器的手动用例）
│  └─ client/                  udp-punch：GPUI 界面（app.rs 状态与渲染、theme.rs 配色）
├─ vendor/
│  ├─ gpui/                    gpui 0.3.0（仅替换 DropGuard，Apache-2.0）
│  └─ gpui-macros/             gpui-macros 0.3.0（仅替换 trim_prefix(char)，Apache-2.0）
└─ README.md
```

---

## 已知限制与安全说明

- **仅 IPv4 / 单个 UDP 套接字**；IPv6 与多网卡多路径未实现，本地候选地址包含主出口 IPv4 与回环地址。
- **无端到端加密/身份认证**：房间码为 6 位（约 10 亿组合），配对后数据包由随机 `session/token` 校验，但载荷本身未加密，中继服务器可见明文。请仅在可信网络使用，或自行叠加 VPN/TLS；不要用于公网传输敏感数据。
- 对称型 NAT 的**端口预测**未实现（按设计直接走 TURN，保证成功率和无谓等待）。
- `WSS` 客户端已启用 rustls 根证书；本地示例使用 `ws://`。服务器本身仅提供明文 HTTP/WS，生产环境请置于 TLS 反向代理后（WebSocket 升级需放行）。
- 房间、中继会话仅保存在服务器内存，服务器重启即失效；未实现多实例/水平扩展；中继会话 90 秒无活动自动过期。
- 当前仅在 Windows 11 + MSVC 上实机验证；GPUI 支持 macOS/Linux，但未在本项目测试。界面字体优先使用 `Microsoft YaHei UI` / `Consolas`，其他系统会自动回退。
- 接收端默认手动确认；`--auto-accept` 会无条件接受进入房间的对端文件，请只在可信房间使用。
- **分段校验仍以磁盘内容为准**：每段都是「写盘后读回再哈希」，所以写盘偏移错误、坏块、第三方进程改动都能被发现；它省掉的是「收完之后再整文件读一遍」这一次全量 I/O，而不是放弃落盘校验。代价是每段多一次约 1.18 MB 的读回（刚写完，通常命中页缓存）。
- **分段摘要由发送端提供**：摘要列表与 Merkle 根都来自对端，因此分段校验与整文件校验一样**不能防恶意对端**（对方可以同时伪造数据与摘要）。它只防传输与存储环节的意外损坏。
