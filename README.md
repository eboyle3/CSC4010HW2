# CSC4010 Assignment 2 — P2P UDP Distributed Chat

A symmetrical peer-to-peer distributed chat system built with **Java 17** and custom UDP middleware (`java.net.DatagramSocket`), with zero external runtime dependencies.

## Build & Run Tests

```bash
mvn clean package
```

This compiles the project targeting Java 17, runs the JUnit 5 unit and multi-node UDP integration tests, and produces the runnable JAR `target/p2p-chat-1.0.0.jar`.

## Running Nodes

By default, launching the JAR opens the minimal **Swing GUI** (and automatically falls back to CLI mode on headless machines, or when `--nogui` / `--cli` is passed).

### 1. Zero-Configuration Discovery (No Starter IP/Port Needed)

```bash
# Terminal / Machine 1 — Start a node on named network 'lab-alpha'
java -jar target/p2p-chat-1.0.0.jar --nick Alice --network lab-alpha

# Terminal / Machine 2 — Auto-discover and join without specifying any IP or port
java -jar target/p2p-chat-1.0.0.jar --nick Bob --auto-join
```

Or open the **Discovery (Networks & Nodes)** tab in the Swing GUI (or run `/networks` and `/join-net <name>` in CLI) to browse all active chat networks on the host/LAN and join any network with one click.

### 2. Explicit Peer Connection (Localhost, VMs, or Physical Lab Machines)

```bash
# Terminal 1 — Start initial node on UDP port 5001
java -jar target/p2p-chat-1.0.0.jar --port 5001 --nick Alice

# Terminal 2 — Join via Node 1
java -jar target/p2p-chat-1.0.0.jar --port 5002 --nick Bob --peer 127.0.0.1:5001

# Terminal 3 — Join via Node 2 with automated Robot Chat enabled
java -jar target/p2p-chat-1.0.0.jar --port 5003 --nick Charlie --peer 127.0.0.1:5002 --robot 2000
```

### 3. Execution Across Multiple VMs or Physical Lab Machines

Ensure the chosen UDP port is reachable between machines on the lab LAN:

```bash
# Machine 1 (e.g. 10.0.0.11)
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-1

# Machine 2 (e.g. 10.0.0.12)
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-2 --peer 10.0.0.11:5000

# Machine 3 (e.g. 10.0.0.13) — CLI mode over SSH
java -jar target/p2p-chat-1.0.0.jar --port 5000 --nick LabPC-3 --peer 10.0.0.12:5000 --cli
```

*(Optional: on multi-NIC VMs, pass `--advertise-host <machine-lan-ip>` to explicitly specify the routable IP shared during peer introductions.)*

## CLI Commands (`--cli` / `--nogui`)

- `<text>` — Send standard `TEXT` chat item
- `/tag <topic> <LOW|NORMAL|HIGH|URGENT> <message>` — Send categorised/tagged message
- `/status <ONLINE|BUSY|AWAY|DO_NOT_DISTURB> [note]` — Send structured status update item
- `/messages` — Show ordered synchronised chat feed
- `/index` — Display consistent network index table
- `/get <index|itemId>` — Retrieve full item details by `#index` or UUID/prefix
- `/search <query>` — Search indexed items by text, topic, priority, status, sender, or UUID
- `/clear` — Clear local copy of chat data items
- `/rebuild` — Clear local copy and rebuild chat data from active network peers
- `/join <host>:<port>` — Join network via a known peer
- `/networks` — Broadcast zero-config discovery scan and list available chat networks
- `/join-net <networkName>` — Join a discovered chat network without needing an IP or port
- `/network <name>` — Switch or create a named chat network
- `/peers` — List active mesh peers and unique node UUIDs
- `/discover-peers` — Query connected peers to discover additional mesh nodes
- `/robot start [ms]` / `/robot stop` — Start/stop automated example chat generation
- `/fail drop <0..100>` | `/fail delay <ms>` | `/fail sever <on|off>` | `/fail malformed [mode]` | `/fail crash` — Simulate unreliable UDP links, malformed packets, or abrupt crashes
- `/quit` — Send `LEAVE` and shut down cleanly
