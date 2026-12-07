# CSC4010 Assignment 2 — Peer-to-Peer UDP Distributed Chat

A symmetrical, decentralised peer-to-peer (P2P) distributed chat system implemented in **Java 17** using custom UDP middleware (`java.net.DatagramSocket` and `java.net.MulticastSocket`) with **zero external runtime dependencies**.

---

## Implemented Features

- **Symmetrical True-P2P UDP Mesh**: Every node runs identical middleware with no central server, coordinator, or single point of failure; surviving peers continue operating and onboarding newcomers even if the initial bootstrap node crashes.
- **Custom CRC-32 UDP Wire Protocol (`P2PCHAT/1`)**: Self-verifying UTF-8 datagram framing with IEEE 802.3 CRC-32 payload checksums, strict UTF-8 decoding, bounds validation, and graceful rejection of corrupted, truncated, or foreign packets (`MalformedPacketException`).
- **Reliable Unicast over UDP**: ACK-backed retransmission for state-bearing packets (`WELCOME`, `PEER_JOINED`, `DATA_ITEM`, `SYNC_REQ`) with UUID deduplication.
- **Unique Identity & Friendly Nicknames**: 128-bit Version-4 UUIDs uniquely identify all nodes and data items across the network, decoupled from human-friendly display nicknames (which do not need to be unique).
- **Lamport Total Ordering & Consistent Network Index**: Logical Lamport clocks with deterministic `(lamportTimestamp, originNodeId, itemId)` tie-breaking guarantee identical message ordering and 1-based `#1..#N` indexes across all synchronised nodes, supporting direct lookup by `#index` or UUID/prefix and multi-field search.
- **Complex Data Items**: Supports standard `TEXT` messages, categorised `TAGGED` messages (`topic` + `Priority`: `LOW`, `NORMAL`, `HIGH`, `URGENT`), and structured `STATUS` updates (`ONLINE`, `BUSY`, `AWAY`, `DO_NOT_DISTURB` + note).
- **Zero-Config Chat Network Discovery**: Shared IPv4 multicast (`239.255.40.10:54010`) and subnet/loopback UDP broadcasts (`NET_DISCOVER_REQ` / `NET_ANNOUNCE`) allow nodes to discover and join named chat networks without starter IP/port data, while isolating traffic across distinct network names.
- **Node Discovery from Other Nodes**: Peers discover other mesh members both on join (`WELCOME`) and periodically via `PEER_LIST` gossip, using direct candidate probing to prevent dead/crashed nodes from being resurrected by stale gossip.
- **Clear Local Copy & Rebuild from Network**: Nodes can wipe their local `DataStore` (`Clear Local Copy` / `/clear`) while staying connected and reconstruct the full ordered dataset from active peers (`Rebuild from Network` / `Clear & Rebuild` / `/rebuild`) via `SYNC_REQ`.
- **Graceful & Unexpected Disconnection Handling**: Clean exits broadcast `LEAVE` for immediate peer removal; abrupt crashes/force-quits are detected via periodic `HEARTBEAT`s and timeout reaping.
- **Automated Robot Chat & Network Fault Simulator**: Built-in robot generator producing varied `TEXT`, `TAGGED`, and `STATUS` items, paired with live controls for UDP packet drop (`0–100%`), latency (`ms`), silent link isolation, malformed packet injection, and abrupt socket crash simulation.
- **DPI-Scaled Swing GUI & Headless CLI**: Minimal Swing GUI (`17pt` default with live `A-` / `A+` scaling) alongside a full interactive terminal CLI (`--cli` / `--nogui`, auto-selected on headless hosts).

---

## Build & Run Automated Tests

Requires **JDK 17+** and **Apache Maven 3.8+**:

```bash
mvn clean package
```

This compiles all sources with `--release 17`, executes the 8 JUnit 5 unit and multi-node UDP integration tests (`WireCodecAndStoreTest`, `P2pNetworkIntegrationTest`, `DiscoveryIntegrationTest`), and produces the self-contained runnable JAR `target/p2p-chat-1.0.0.jar`.

---

## Startup CLI Options

```text
Usage: java -jar target/p2p-chat-1.0.0.jar [options]
```

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--host`, `-H <ip>` | `0.0.0.0` | Local network interface IP to bind |
| `--port`, `-p <port>` | `0` (ephemeral) | UDP port to listen on (`1..65535`, or `0` for OS-assigned) |
| `--advertise-host <ip>` | Auto-detected | Explicit routable LAN IP to advertise on multi-NIC VMs/hosts |
| `--nick`, `-n <name>` | `Node-<rand>` | Friendly display nickname for this node |
| `--network`, `-N <name>` | `default` | Active chat network name (isolates separate networks on a LAN) |
| `--auto-join` | Off | Discover and join an active chat network with zero starter data |
| `--discovery-port <port>` | `54010` | UDP multicast/broadcast port for network discovery (`0` disables) |
| `--peer`, `-j <host:port>` | None | Known bootstrap peer to join on startup (repeatable) |
| `--cli`, `--nogui` | Off | Run interactive terminal CLI instead of the Swing GUI |
| `--robot [intervalMs]` | Off (`2500` ms) | Start automated robot chat data generation immediately |
| `--drop-rate <0.0..1.0>` | `0.0` | Initial simulated UDP packet drop probability |
| `--delay-ms <ms>` | `0` | Initial simulated UDP packet transmission delay in ms |
| `--font-size <pt>` | `17` | Initial Swing GUI base font size in points (`11..32`) |
| `--help`, `-h` | — | Print usage summary and exit |

---

## Running Nodes

### 1. Zero-Configuration Discovery (No Starter IP/Port Needed)

```bash
# Terminal / Machine 1 — Start a node on named network 'lab-alpha'
java -jar target/p2p-chat-1.0.0.jar --nick Eoin --network lab-alpha

# Terminal / Machine 2 — Auto-discover and join without specifying any IP or port
java -jar target/p2p-chat-1.0.0.jar --nick Allan --auto-join
```

Alternatively, launch without `--auto-join` and open the **Discovery (Networks & Nodes)** tab in the Swing GUI (or run `/networks` and `/join-net <name>` in CLI) to scan active chat networks on the host/LAN and join any network with one click.

### 2. Explicit Peer Connection (Localhost)

```bash
# Terminal 1 — Start initial node on UDP port 5001
java -jar target/p2p-chat-1.0.0.jar --port 5001 --nick Eoin

# Terminal 2 — Join via Node 1 (receives existing chat history automatically)
java -jar target/p2p-chat-1.0.0.jar --port 5002 --nick Allan --peer 127.0.0.1:5001

# Terminal 3 — Join via Node 2 with automated Robot Chat enabled
java -jar target/p2p-chat-1.0.0.jar --port 5003 --nick Patrick --peer 127.0.0.1:5002 --robot 2000
```

### 3. Execution Across Multiple VMs or Physical Lab Machines

Ensure UDP traffic on your chosen port (and discovery port `54010` if using zero-config discovery) is permitted between machines on the subnet:

```bash
# Machine 1 (e.g. 10.0.0.11)
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-1 --network csb-lab

# Machine 2 (e.g. 10.0.0.12) — Join via explicit LAN IP (or use --auto-join)
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-2 --network csb-lab --peer 10.0.0.11:5000

# Machine 3 (e.g. 10.0.0.13) — Headless CLI mode over SSH
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-3 --network csb-lab --peer 10.0.0.12:5000 --cli
```

*(On multi-NIC VMs, pass `--advertise-host <machine-lan-ip>` if needed to override automatic LAN IPv4 selection.)*

---

## Swing GUI Guide

- **Top Identity & Connection Bar**: Displays active network name, short Node UUID, local UDP endpoint, and live Lamport clock; allows updating your friendly nickname, joining a peer (`host:port`), and scaling UI font size live (**`A-` / `A+`**).
- **Synchronised Chat Tab**: Displays all network items in deterministic total order, with **`Clear Local Copy`**, **`Rebuild from Network`**, and **`Clear & Rebuild`** actions at the top.
- **Network Index & Search Tab**: Live table of consistent `#1..#N` network indexes with multi-field search/filtering and **`Retrieve by #Index / ID`** full-metadata inspection.
- **Discovery (Networks & Nodes) Tab**: Create/switch named chat networks, broadcast zero-config **`Scan Networks`** queries, **`Join Selected Network`** without typing IPs/ports, and trigger **`Discover Peers from Nodes`**.
- **Right Sidebar**: Displays connected mesh peers, **Robot & Failure Simulation** controls (Robot toggle + interval, UDP Drop %, UDP Delay ms, Sever Link isolation, **Inject Malformed UDP Packet**, and **Simulate Crash**), and the live **Middleware Events** log.
- **Bottom Composer**: Publishes `TEXT`, `TAGGED` (Topic + Priority), or `STATUS` data items.

---

## Interactive CLI Commands (`--cli` / `--nogui`)

- `<message>` — Send standard `TEXT` chat item
- `/tag <topic> <LOW|NORMAL|HIGH|URGENT> <message>` — Send categorised/tagged message
- `/status <ONLINE|BUSY|AWAY|DO_NOT_DISTURB> [note]` — Send structured status update item
- `/messages` — Show all synchronised chat items in total order
- `/index` — Display the consistent network index table
- `/get <index|itemId>` — Retrieve full item metadata by `#index` or Item UUID/prefix
- `/search <query>` — Search indexed items by text, topic, priority, status, nickname, or UUID
- `/clear` — Clear this node's local copy of chat data
- `/rebuild` — Clear local copy and rebuild chat data from active network peers (`SYNC_REQ`)
- `/join <host>:<port>` — Join network via a known peer endpoint
- `/networks` — Broadcast zero-config discovery scan and list discovered chat networks
- `/join-net <networkName>` — Join a discovered chat network by name without starter IP/port
- `/network <name>` — Switch or create a named chat network
- `/peers` — List active mesh peers and full Node UUIDs
- `/discover-peers` — Query connected peers to discover additional mesh nodes (`PEER_LIST`)
- `/nick <name>` — Update friendly display nickname
- `/robot start [ms]` | `/robot stop` — Start or stop automated robot chat generation
- `/fail drop <0..100>` | `/fail delay <ms>` | `/fail sever <on|off>` | `/fail malformed [corrupt-crc|bad-header|truncated|binary]` | `/fail crash` — Simulate unreliable UDP links, malformed datagrams, or abrupt crashes
- `/info` — Display local node identity, network, Lamport clock, and fault statistics
- `/help` — List all CLI commands
- `/quit` — Broadcast `LEAVE` and shut down cleanly

---

## Package Structure

- `uk.ac.qub.csc4010.chat` — `Main` entry point and CLI flag parser
- `uk.ac.qub.csc4010.chat.model` — `ChatItem`, `IndexedChatItem`, `PeerInfo`, `ItemType`, `Priority`, `UserStatus`
- `uk.ac.qub.csc4010.chat.store` — Thread-safe deduplicated, Lamport-ordered `DataStore`
- `uk.ac.qub.csc4010.chat.protocol` — `PacketType`, `Packet`, `PeerEndpoint`, `WireCodec` (`P2PCHAT/1` + CRC-32), `MalformedPacketException`
- `uk.ac.qub.csc4010.chat.discovery` — `NetworkDiscoveryService` (`MulticastSocket` + broadcast) and `DiscoveredNetwork`
- `uk.ac.qub.csc4010.chat.net` — `FailureSimulator` (packet drop, latency, link isolation)
- `uk.ac.qub.csc4010.chat.node` — `ChatNode` P2P UDP middleware, `NodeConfig`, `NodeListener`
- `uk.ac.qub.csc4010.chat.ui` — `SwingChatWindow` (scaled GUI) and `CliConsole`
