package uk.ac.qub.csc4010.chat.node;

import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.PeerInfo;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;
import uk.ac.qub.csc4010.chat.net.FailureSimulator;
import uk.ac.qub.csc4010.chat.protocol.MalformedPacketException;
import uk.ac.qub.csc4010.chat.protocol.Packet;
import uk.ac.qub.csc4010.chat.protocol.PeerEndpoint;
import uk.ac.qub.csc4010.chat.protocol.WireCodec;
import uk.ac.qub.csc4010.chat.store.DataStore;

import java.io.Closeable;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Symmetrical Peer-to-Peer chat node operating over UDP without any central coordinator.
 */
public final class ChatNode implements Closeable {

    private static final String[] ROBOT_TEXTS = {
            "Checking distributed state consistency across peers.",
            "UDP datagram round-trip nominal on local subnet.",
            "Verifying Lamport logical clock progression.",
            "All indexed items synchronised with mesh peers.",
            "Heartbeat check passed for connected peer nodes."
    };

    private static final String[] ROBOT_TOPICS = {"network", "sync", "lab-demo", "metrics", "alert"};

    private final UUID nodeId = UUID.randomUUID();
    private final NodeConfig config;
    private volatile String nickname;

    private final DataStore dataStore = new DataStore();
    private final FailureSimulator failureSimulator;
    private final Map<UUID, PeerInfo> peers = new ConcurrentHashMap<>();
    private final Map<UUID, PendingDelivery> pendingDeliveries = new ConcurrentHashMap<>();
    private final Map<InetSocketAddress, PendingJoin> pendingJoins = new ConcurrentHashMap<>();
    private final List<NodeListener> listeners = new CopyOnWriteArrayList<>();

    private final AtomicLong lamportClock = new AtomicLong(0L);
    private final AtomicLong malformedPacketsCount = new AtomicLong(0L);
    private final AtomicLong robotSequence = new AtomicLong(0L);
    private final AtomicBoolean running = new AtomicBoolean(false);

    private DatagramSocket socket;
    private int actualListenPort;
    private Thread receiverThread;
    private ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> robotTask;
    private volatile long robotIntervalMs = 2_500L;

    private static final class PendingDelivery {
        final Packet packet;
        final byte[] encodedBytes;
        final UUID targetNodeId;
        final InetSocketAddress targetAddress;
        volatile long lastSentMs;
        volatile int attempts;

        PendingDelivery(Packet packet, byte[] encodedBytes, UUID targetNodeId, InetSocketAddress targetAddress, long now) {
            this.packet = packet;
            this.encodedBytes = encodedBytes;
            this.targetNodeId = targetNodeId;
            this.targetAddress = targetAddress;
            this.lastSentMs = now;
            this.attempts = 1;
        }
    }

    private static final class PendingJoin {
        final InetSocketAddress targetAddress;
        volatile long lastSentMs;
        volatile int attempts;

        PendingJoin(InetSocketAddress targetAddress, long now) {
            this.targetAddress = targetAddress;
            this.lastSentMs = now;
            this.attempts = 1;
        }
    }

    public ChatNode(NodeConfig config) {
        this(config, new FailureSimulator());
    }

    public ChatNode(NodeConfig config, FailureSimulator failureSimulator) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.nickname = config.nickname();
        this.failureSimulator = Objects.requireNonNull(failureSimulator, "failureSimulator must not be null");
    }

    public synchronized void start() throws SocketException {
        if (running.get()) {
            return;
        }
        InetSocketAddress bindAddr = new InetSocketAddress(config.bindHost(), config.listenPort());
        this.socket = new DatagramSocket(bindAddr);
        try {
            this.socket.setReceiveBufferSize(262_144);
            this.socket.setSendBufferSize(262_144);
        } catch (SocketException ignored) {
            // Keep OS defaults if buffer hint is restricted
        }
        this.actualListenPort = socket.getLocalPort();
        this.running.set(true);

        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "p2p-node-sched-" + shortNodeId());
            t.setDaemon(true);
            return t;
        });

        this.receiverThread = new Thread(this::receiveLoop, "p2p-udp-recv-" + shortNodeId());
        this.receiverThread.setDaemon(true);
        this.receiverThread.start();

        long retryCheckMs = Math.max(25L, config.ackRetryIntervalMs() / 2);
        scheduler.scheduleAtFixedRate(this::processRetries, retryCheckMs, retryCheckMs, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(
                this::sendHeartbeats,
                config.heartbeatIntervalMs(),
                config.heartbeatIntervalMs(),
                TimeUnit.MILLISECONDS
        );
        long reaperCheckMs = Math.max(50L, config.heartbeatIntervalMs() / 3);
        scheduler.scheduleAtFixedRate(this::reapTimedOutPeers, reaperCheckMs, reaperCheckMs, TimeUnit.MILLISECONDS);

        emitSystemEvent("Node started: " + nickname + " (" + nodeId + ") listening on UDP "
                + localDisplayAddress() + ":" + actualListenPort);
    }

    public UUID nodeId() {
        return nodeId;
    }

    public String shortNodeId() {
        return nodeId.toString().substring(0, 8);
    }

    public String nickname() {
        return nickname;
    }

    public void setNickname(String newNickname) {
        if (newNickname == null || newNickname.isBlank()) {
            throw new IllegalArgumentException("Nickname must not be blank");
        }
        this.nickname = newNickname.trim();
        emitSystemEvent("Nickname updated to '" + this.nickname + "'");
    }

    public int listenPort() {
        return actualListenPort;
    }

    public boolean isRunning() {
        return running.get();
    }

    public long currentLamportClock() {
        return lamportClock.get();
    }

    public long malformedPacketsRejected() {
        return malformedPacketsCount.get();
    }

    public FailureSimulator failureSimulator() {
        return failureSimulator;
    }

    public DataStore dataStore() {
        return dataStore;
    }

    public void addListener(NodeListener listener) {
        if (listener != null) {
            listeners.add(listener);
        }
    }

    public void removeListener(NodeListener listener) {
        listeners.remove(listener);
    }

    public List<PeerInfo> activePeers() {
        List<PeerInfo> list = new ArrayList<>(peers.values());
        list.sort(Comparator.comparing(PeerInfo::nickname).thenComparing(p -> p.nodeId().toString()));
        return List.copyOf(list);
    }

    public List<IndexedChatItem> indexedItems() {
        return dataStore.getIndexedItems();
    }

    public Optional<IndexedChatItem> retrieveByIndex(int index) {
        return dataStore.getByIndex(index);
    }

    public Optional<IndexedChatItem> retrieveById(String idOrPrefix) {
        return dataStore.getByIdOrPrefix(idOrPrefix);
    }

    public List<IndexedChatItem> searchItems(String query) {
        return dataStore.search(query);
    }

    /**
     * Initiates joining the P2P network via a known peer host:port.
     */
    public void joinPeer(String host, int port) {
        ensureRunning();
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Port must be between 1 and 65535");
        }
        InetSocketAddress target = new InetSocketAddress(host.trim(), port);
        if (target.isUnresolved()) {
            throw new IllegalArgumentException("Cannot resolve peer host: " + host);
        }
        long now = System.currentTimeMillis();
        pendingJoins.put(target, new PendingJoin(target, now));
        Packet joinReq = Packet.joinRequest(nodeId, nickname, actualListenPort, nextLamport());
        sendRawPacket(WireCodec.encode(joinReq), target, true);
        emitSystemEvent("Sent JOIN_REQ to " + target.getHostString() + ":" + target.getPort());
    }

    /**
     * Publishes a standard textual chat message to all nodes on the network.
     */
    public ChatItem sendTextMessage(String content) {
        ensureRunning();
        if (content == null || content.isBlank()) {
            throw new IllegalArgumentException("Message content must not be empty");
        }
        ChatItem item = ChatItem.text(nodeId, nickname, nextLamport(), content.trim());
        publishLocalItem(item);
        return item;
    }

    /**
     * Publishes a categorised/tagged message with topic and priority.
     */
    public ChatItem sendTaggedMessage(String topic, Priority priority, String content) {
        ensureRunning();
        if (content == null || content.isBlank()) {
            throw new IllegalArgumentException("Tagged message content must not be empty");
        }
        ChatItem item = ChatItem.tagged(nodeId, nickname, nextLamport(), topic, priority, content.trim());
        publishLocalItem(item);
        return item;
    }

    /**
     * Publishes a structured node/user status update item.
     */
    public ChatItem sendStatusUpdate(UserStatus status, String note) {
        ensureRunning();
        ChatItem item = ChatItem.statusUpdate(nodeId, nickname, nextLamport(), status, note);
        publishLocalItem(item);
        return item;
    }

    private void publishLocalItem(ChatItem item) {
        if (dataStore.add(item)) {
            notifyItemsUpdated(item);
        }
        for (PeerInfo peer : peers.values()) {
            sendReliable(
                    Packet.dataItem(nodeId, nickname, actualListenPort, nextLamport(), item),
                    peer.nodeId(),
                    peer.address()
            );
        }
    }

    /**
     * Starts automated robot chat generation at the requested interval.
     */
    public synchronized void startRobot(long intervalMs) {
        ensureRunning();
        if (intervalMs < 100L) {
            throw new IllegalArgumentException("Robot interval must be at least 100 ms");
        }
        stopRobot();
        this.robotIntervalMs = intervalMs;
        this.robotTask = scheduler.scheduleAtFixedRate(
                this::emitRobotItem,
                150L,
                intervalMs,
                TimeUnit.MILLISECONDS
        );
        emitSystemEvent("Robot chat started (every " + intervalMs + " ms)");
    }

    public synchronized void stopRobot() {
        ScheduledFuture<?> current = this.robotTask;
        if (current != null) {
            current.cancel(false);
            this.robotTask = null;
            emitSystemEvent("Robot chat stopped");
        }
    }

    public boolean isRobotRunning() {
        ScheduledFuture<?> current = this.robotTask;
        return current != null && !current.isDone();
    }

    public long robotIntervalMs() {
        return robotIntervalMs;
    }

    private void emitRobotItem() {
        if (!running.get()) {
            return;
        }
        try {
            long seq = robotSequence.incrementAndGet();
            ThreadLocalRandom rng = ThreadLocalRandom.current();
            int choice = (int) (seq % 4);
            switch (choice) {
                case 0, 1 -> {
                    String msg = ROBOT_TEXTS[rng.nextInt(ROBOT_TEXTS.length)] + " [auto #" + seq + "]";
                    sendTextMessage(msg);
                }
                case 2 -> {
                    String topic = ROBOT_TOPICS[rng.nextInt(ROBOT_TOPICS.length)];
                    Priority[] priorities = Priority.values();
                    Priority prio = priorities[rng.nextInt(priorities.length)];
                    sendTaggedMessage(topic, prio, "Automated telemetry item #" + seq + " from " + nickname);
                }
                default -> {
                    UserStatus[] states = UserStatus.values();
                    UserStatus st = states[rng.nextInt(states.length)];
                    sendStatusUpdate(st, "Robot cycle #" + seq);
                }
            }
        } catch (Exception e) {
            emitSystemEvent("Robot chat error: " + e.getMessage());
        }
    }

    /**
     * Intentionally transmits malformed UDP packets to all active peers to demonstrate
     * graceful network/software fault handling.
     */
    public int injectMalformedPacketToPeers(String mode) {
        ensureRunning();
        byte[] badPayload = switch (mode == null ? "corrupt-crc" : mode.trim().toLowerCase()) {
            case "bad-header" -> "WRONGPROTO/9|deadbeef\ntype=HEARTBEAT\n".getBytes(StandardCharsets.UTF_8);
            case "truncated" -> "P2PCHAT/1|0\ntype=DATA_ITEM\n".getBytes(StandardCharsets.UTF_8);
            case "binary" -> new byte[]{(byte) 0xFF, (byte) 0xFE, 0x00, (byte) 0xC3, 0x28, 0x0A, 0x13};
            default -> {
                byte[] valid = WireCodec.encode(Packet.heartbeat(nodeId, nickname, actualListenPort, nextLamport()));
                valid[valid.length - 2] ^= 0x5A; // Flip bits so CRC32 fails
                yield valid;
            }
        };

        int count = 0;
        for (PeerInfo peer : peers.values()) {
            sendRawBytesDirect(badPayload, peer.address());
            count++;
        }
        emitSystemEvent("Injected malformed '" + mode + "' UDP datagram to " + count + " peer(s)");
        return count;
    }

    /**
     * Abruptly terminates this node's socket and background threads WITHOUT sending LEAVE,
     * simulating an unexpected process crash / power loss.
     */
    public synchronized void simulateCrash() {
        if (!running.getAndSet(false)) {
            return;
        }
        stopInternalResources();
        emitSystemEvent("Node crashed abruptly (no LEAVE sent; socket closed immediately)");
    }

    /**
     * Gracefully disconnects from the P2P network by notifying peers with LEAVE before closing.
     */
    @Override
    public synchronized void close() {
        if (!running.getAndSet(false)) {
            return;
        }
        if (!failureSimulator.isLinkSevered() && socket != null && !socket.isClosed()) {
            byte[] leaveBytes = WireCodec.encode(Packet.leave(nodeId, nickname, actualListenPort, nextLamport()));
            for (PeerInfo peer : peers.values()) {
                sendRawBytesDirect(leaveBytes, peer.address());
            }
        }
        stopInternalResources();
        emitSystemEvent("Node shut down gracefully");
    }

    private void stopInternalResources() {
        ScheduledFuture<?> rt = this.robotTask;
        if (rt != null) {
            rt.cancel(true);
            this.robotTask = null;
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        pendingDeliveries.clear();
        pendingJoins.clear();
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
    }

    private void receiveLoop() {
        byte[] buffer = new byte[WireCodec.MAX_DATAGRAM_BYTES + 512];
        while (running.get()) {
            DatagramPacket datagram = new DatagramPacket(buffer, buffer.length);
            try {
                socket.receive(datagram);
            } catch (SocketException se) {
                if (!running.get()) {
                    break;
                }
                emitSystemEvent("UDP socket warning: " + se.getMessage());
                continue;
            } catch (IOException ioe) {
                if (running.get()) {
                    emitSystemEvent("UDP I/O error: " + ioe.getMessage());
                }
                continue;
            }

            if (failureSimulator.isLinkSevered()) {
                // Node is simulating total network isolation
                continue;
            }

            InetAddress srcAddr = datagram.getAddress();
            int srcSocketPort = datagram.getPort();
            String sourceLabel = (srcAddr != null ? srcAddr.getHostAddress() : "unknown") + ":" + srcSocketPort;

            Packet packet;
            try {
                packet = WireCodec.decode(datagram.getData(), datagram.getOffset(), datagram.getLength());
            } catch (MalformedPacketException mpe) {
                long total = malformedPacketsCount.incrementAndGet();
                emitSystemEvent("Ignored malformed UDP packet (#" + total + ") from "
                        + sourceLabel + " — " + mpe.getMessage());
                continue;
            } catch (RuntimeException re) {
                long total = malformedPacketsCount.incrementAndGet();
                emitSystemEvent("Ignored unexpected packet error (#" + total + ") from "
                        + sourceLabel + " — " + re.getMessage());
                continue;
            }

            try {
                handlePacket(packet, srcAddr);
            } catch (Exception e) {
                emitSystemEvent("Error handling " + packet.type() + " from " + sourceLabel + ": " + e.getMessage());
            }
        }
    }

    private void handlePacket(Packet packet, InetAddress sourceIp) {
        if (packet.senderId().equals(this.nodeId)) {
            return;
        }

        onReceiveLamport(packet.lamportClock());
        long now = System.currentTimeMillis();
        String observedHost = sourceIp.getHostAddress();
        InetSocketAddress senderEndpoint = new InetSocketAddress(observedHost, packet.senderListenPort());

        if (packet.type() != uk.ac.qub.csc4010.chat.protocol.PacketType.LEAVE) {
            upsertPeer(packet.senderId(), packet.senderNickname(), senderEndpoint, now);
        }

        if (packet.ackRequired()) {
            Packet ack = Packet.ack(nodeId, nickname, actualListenPort, nextLamport(), packet.packetId());
            sendRawPacket(WireCodec.encode(ack), senderEndpoint, true);
        }

        switch (packet.type()) {
            case ACK -> {
                if (packet.ackTargetPacketId() != null) {
                    pendingDeliveries.remove(packet.ackTargetPacketId());
                }
            }
            case JOIN_REQ -> handleJoinRequest(packet.senderId(), packet.senderNickname(), senderEndpoint);
            case WELCOME -> handleWelcome(senderEndpoint, packet.peers(), now);
            case PEER_JOINED -> {
                PeerEndpoint p = packet.announcedPeer();
                if (p != null && !p.nodeId().equals(this.nodeId) && !p.nodeId().equals(packet.senderId())) {
                    boolean added = upsertPeer(p.nodeId(), p.nickname(), p.toSocketAddress(), now);
                    if (added) {
                        // Send a direct heartbeat so bidirectional routing is established immediately
                        Packet hb = Packet.heartbeat(nodeId, nickname, actualListenPort, nextLamport());
                        sendRawPacket(WireCodec.encode(hb), p.toSocketAddress(), true);
                    }
                }
            }
            case DATA_ITEM -> {
                ChatItem item = packet.chatItem();
                if (item != null) {
                    onReceiveLamport(item.lamportTimestamp());
                    if (dataStore.add(item)) {
                        notifyItemsUpdated(item);
                    }
                }
            }
            case HEARTBEAT -> {
                // upsertPeer already refreshed liveness timestamp
            }
            case LEAVE -> handlePeerLeave(packet.senderId(), packet.senderNickname());
        }
    }

    private void handleJoinRequest(UUID joinerId, String joinerNick, InetSocketAddress joinerEndpoint) {
        List<PeerEndpoint> snapshotForJoiner = new ArrayList<>();
        List<PeerInfo> otherPeers = new ArrayList<>();
        for (PeerInfo existing : peers.values()) {
            if (!existing.nodeId().equals(joinerId)) {
                otherPeers.add(existing);
                String reachableHost = resolveHostForRecipient(existing.address(), joinerEndpoint);
                snapshotForJoiner.add(new PeerEndpoint(
                        existing.nodeId(),
                        existing.nickname(),
                        reachableHost,
                        existing.address().getPort()
                ));
            }
        }

        Packet welcome = Packet.welcome(nodeId, nickname, actualListenPort, nextLamport(), snapshotForJoiner);
        sendReliable(welcome, joinerId, joinerEndpoint);

        // Announce the new peer to all existing peers in the mesh
        for (PeerInfo other : otherPeers) {
            String joinerHostForOther = resolveHostForRecipient(joinerEndpoint, other.address());
            PeerEndpoint announced = new PeerEndpoint(
                    joinerId,
                    joinerNick,
                    joinerHostForOther,
                    joinerEndpoint.getPort()
            );
            Packet notice = Packet.peerJoined(nodeId, nickname, actualListenPort, nextLamport(), announced);
            sendReliable(notice, other.nodeId(), other.address());
        }

        // Synchronise all current network chat data items to the newly joined node
        List<ChatItem> history = dataStore.getAllItems();
        for (ChatItem item : history) {
            Packet syncPkt = Packet.dataItem(nodeId, nickname, actualListenPort, nextLamport(), item);
            sendReliable(syncPkt, joinerId, joinerEndpoint);
        }
        emitSystemEvent("Welcomed peer " + joinerNick + " (" + joinerId.toString().substring(0, 8)
                + ") and queued " + history.size() + " existing item(s) for sync");
    }

    private void handleWelcome(InetSocketAddress welcomerAddr, List<PeerEndpoint> discoveredPeers, long now) {
        pendingJoins.entrySet().removeIf(entry ->
                entry.getKey().getPort() == welcomerAddr.getPort()
                        && (entry.getKey().equals(welcomerAddr)
                        || isLoopbackEquivalent(entry.getKey().getAddress(), welcomerAddr.getAddress()))
        );

        for (PeerEndpoint p : discoveredPeers) {
            if (p.nodeId().equals(this.nodeId)) {
                continue;
            }
            InetSocketAddress peerSocketAddr = p.toSocketAddress();
            upsertPeer(p.nodeId(), p.nickname(), peerSocketAddr, now);

            String myHostForPeer = resolveSelfHostFor(peerSocketAddr);
            PeerEndpoint selfEndpoint = new PeerEndpoint(nodeId, nickname, myHostForPeer, actualListenPort);
            Packet greet = Packet.peerJoined(nodeId, nickname, actualListenPort, nextLamport(), selfEndpoint);
            sendReliable(greet, p.nodeId(), peerSocketAddr);
        }
    }

    private void handlePeerLeave(UUID leavingId, String leavingNick) {
        PeerInfo removed = peers.remove(leavingId);
        clearPendingForPeer(leavingId);
        if (removed != null) {
            notifyPeersUpdated();
            emitSystemEvent("Peer disconnected gracefully: " + leavingNick
                    + " (" + leavingId.toString().substring(0, 8) + ")");
        }
    }

    private boolean upsertPeer(UUID peerId, String peerNick, InetSocketAddress endpoint, long seenAtMs) {
        final boolean[] added = {false};
        peers.compute(peerId, (id, existing) -> {
            if (existing == null) {
                added[0] = true;
                return new PeerInfo(id, peerNick, endpoint, seenAtMs);
            }
            existing.update(peerNick, endpoint, seenAtMs);
            return existing;
        });
        if (added[0]) {
            notifyPeersUpdated();
            emitSystemEvent("Peer connected: " + peerNick + " (" + peerId.toString().substring(0, 8)
                    + ") @ " + endpoint.getHostString() + ":" + endpoint.getPort());
        }
        return added[0];
    }

    private void sendReliable(Packet packet, UUID targetNodeId, InetSocketAddress targetAddress) {
        byte[] bytes = WireCodec.encode(packet);
        long now = System.currentTimeMillis();
        pendingDeliveries.put(
                packet.packetId(),
                new PendingDelivery(packet, bytes, targetNodeId, targetAddress, now)
        );
        sendRawPacket(bytes, targetAddress, true);
    }

    private void processRetries() {
        if (!running.get()) {
            return;
        }
        long now = System.currentTimeMillis();

        // Retry unacknowledged JOIN_REQ handshakes
        for (Map.Entry<InetSocketAddress, PendingJoin> entry : pendingJoins.entrySet()) {
            PendingJoin pj = entry.getValue();
            if (now - pj.lastSentMs >= config.ackRetryIntervalMs()) {
                if (pj.attempts > config.maxRetries()) {
                    pendingJoins.remove(entry.getKey());
                    emitSystemEvent("Join attempt timed out for " + pj.targetAddress.getHostString()
                            + ":" + pj.targetAddress.getPort());
                } else {
                    pj.attempts++;
                    pj.lastSentMs = now;
                    Packet joinReq = Packet.joinRequest(nodeId, nickname, actualListenPort, nextLamport());
                    sendRawPacket(WireCodec.encode(joinReq), pj.targetAddress, true);
                }
            }
        }

        // Retry unacknowledged reliable packets
        for (Map.Entry<UUID, PendingDelivery> entry : pendingDeliveries.entrySet()) {
            PendingDelivery pd = entry.getValue();
            if (!peers.containsKey(pd.targetNodeId)) {
                pendingDeliveries.remove(entry.getKey());
                continue;
            }
            if (now - pd.lastSentMs >= config.ackRetryIntervalMs()) {
                if (pd.attempts > config.maxRetries()) {
                    pendingDeliveries.remove(entry.getKey());
                } else {
                    pd.attempts++;
                    pd.lastSentMs = now;
                    sendRawPacket(pd.encodedBytes, pd.targetAddress, true);
                }
            }
        }
    }

    private void sendHeartbeats() {
        if (!running.get() || peers.isEmpty()) {
            return;
        }
        byte[] hbBytes = WireCodec.encode(Packet.heartbeat(nodeId, nickname, actualListenPort, nextLamport()));
        for (PeerInfo peer : peers.values()) {
            sendRawPacket(hbBytes, peer.address(), true);
        }
    }

    private void reapTimedOutPeers() {
        if (!running.get() || peers.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        List<PeerInfo> timedOut = new ArrayList<>();
        for (PeerInfo peer : peers.values()) {
            if (now - peer.lastSeenMs() > config.peerTimeoutMs()) {
                if (peers.remove(peer.nodeId(), peer)) {
                    clearPendingForPeer(peer.nodeId());
                    timedOut.add(peer);
                }
            }
        }
        if (!timedOut.isEmpty()) {
            notifyPeersUpdated();
            for (PeerInfo dead : timedOut) {
                emitSystemEvent("Peer timed out (unexpected disconnect/crash): "
                        + dead.nickname() + " (" + dead.shortNodeId() + ")");
            }
        }
    }

    private void clearPendingForPeer(UUID peerId) {
        pendingDeliveries.entrySet().removeIf(e -> peerId.equals(e.getValue().targetNodeId));
    }

    private void sendRawPacket(byte[] bytes, InetSocketAddress target, boolean applyFaultSimulation) {
        if (!running.get()) {
            return;
        }
        if (applyFaultSimulation && failureSimulator.shouldDropPacket()) {
            return;
        }
        int delay = applyFaultSimulation ? failureSimulator.delayMs() : 0;
        if (delay > 0 && scheduler != null && !scheduler.isShutdown()) {
            scheduler.schedule(() -> sendRawBytesDirect(bytes, target), delay, TimeUnit.MILLISECONDS);
        } else {
            sendRawBytesDirect(bytes, target);
        }
    }

    private void sendRawBytesDirect(byte[] bytes, InetSocketAddress target) {
        DatagramSocket s = this.socket;
        if (s == null || s.isClosed()) {
            return;
        }
        try {
            DatagramPacket dgram = new DatagramPacket(bytes, bytes.length, target);
            s.send(dgram);
        } catch (IOException ioe) {
            if (running.get()) {
                emitSystemEvent("UDP send failed to " + target + ": " + ioe.getMessage());
            }
        }
    }

    private long nextLamport() {
        return lamportClock.incrementAndGet();
    }

    private long onReceiveLamport(long remoteClock) {
        return lamportClock.updateAndGet(local -> Math.max(local, remoteClock) + 1L);
    }

    private void notifyItemsUpdated(ChatItem addedItem) {
        List<IndexedChatItem> snapshot = dataStore.getIndexedItems();
        IndexedChatItem matching = null;
        for (IndexedChatItem item : snapshot) {
            if (item.item().itemId().equals(addedItem.itemId())) {
                matching = item;
                break;
            }
        }
        for (NodeListener listener : listeners) {
            listener.onItemsUpdated(snapshot, matching);
        }
    }

    private void notifyPeersUpdated() {
        List<PeerInfo> snapshot = activePeers();
        for (NodeListener listener : listeners) {
            listener.onPeersUpdated(snapshot);
        }
    }

    private void emitSystemEvent(String msg) {
        for (NodeListener listener : listeners) {
            listener.onSystemEvent(msg);
        }
    }

    private void ensureRunning() {
        if (!running.get()) {
            throw new IllegalStateException("ChatNode is not running");
        }
    }

    private String resolveHostForRecipient(InetSocketAddress subjectAddr, InetSocketAddress recipientAddr) {
        InetAddress subjIp = subjectAddr.getAddress();
        InetAddress recIp = recipientAddr.getAddress();
        if (subjIp != null && subjIp.isLoopbackAddress() && recIp != null && !recIp.isLoopbackAddress()) {
            return localAdvertiseIp();
        }
        return subjectAddr.getHostString();
    }

    private String resolveSelfHostFor(InetSocketAddress recipientAddr) {
        InetAddress recIp = recipientAddr.getAddress();
        if (recIp != null && recIp.isLoopbackAddress()) {
            return "127.0.0.1";
        }
        return localAdvertiseIp();
    }

    public String localDisplayAddress() {
        if (config.advertiseHost() != null) {
            return config.advertiseHost();
        }
        if (!"0.0.0.0".equals(config.bindHost()) && !"::".equals(config.bindHost())) {
            return config.bindHost();
        }
        return detectLanIpv4().orElse("127.0.0.1");
    }

    private String localAdvertiseIp() {
        if (config.advertiseHost() != null) {
            return config.advertiseHost();
        }
        if (!"0.0.0.0".equals(config.bindHost()) && !"::".equals(config.bindHost())) {
            return config.bindHost();
        }
        return detectLanIpv4().orElse("127.0.0.1");
    }

    private static boolean isLoopbackEquivalent(InetAddress a, InetAddress b) {
        return a != null && b != null && a.isLoopbackAddress() && b.isLoopbackAddress();
    }

    private static Optional<String> detectLanIpv4() {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces == null) {
                return Optional.empty();
            }
            while (interfaces.hasMoreElements()) {
                NetworkInterface nif = interfaces.nextElement();
                if (!nif.isUp() || nif.isLoopback()) {
                    continue;
                }
                Enumeration<InetAddress> addrs = nif.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        return Optional.of(addr.getHostAddress());
                    }
                }
            }
        } catch (SocketException ignored) {
        }
        return Optional.empty();
    }
}
