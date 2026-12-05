package uk.ac.qub.csc4010.chat.discovery;

import uk.ac.qub.csc4010.chat.protocol.MalformedPacketException;
import uk.ac.qub.csc4010.chat.protocol.Packet;
import uk.ac.qub.csc4010.chat.protocol.PacketType;
import uk.ac.qub.csc4010.chat.protocol.PeerEndpoint;
import uk.ac.qub.csc4010.chat.protocol.WireCodec;

import java.io.Closeable;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.InterfaceAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Zero-starter-data UDP network discovery service using IPv4 Multicast (239.255.40.10)
 * combined with subnet/loopback UDP broadcast so nodes discover active chat networks
 * across both multiple physical lab machines/VMs and multiple processes on a single host.
 */
public final class NetworkDiscoveryService implements Closeable {

    public static final String MULTICAST_GROUP_IP = "239.255.40.10";
    public static final int DEFAULT_DISCOVERY_PORT = 54_010;
    private static final long DEFAULT_ENTRY_TTL_MS = 15_000L;

    private final int discoveryPort;
    private final long entryTtlMs;
    private final UUID localNodeId;
    private final BiConsumer<Packet, InetAddress> onPacketReceived;
    private final Consumer<String> eventLogger;

    private final Map<UUID, ObservedAnnouncement> announcementsByNode = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private MulticastSocket discoverySocket;
    private Thread listenerThread;

    private record ObservedAnnouncement(
            String networkName,
            PeerEndpoint endpoint,
            int reportedNodeCount,
            int reportedItemCount,
            long seenAtMs
    ) {
    }

    public NetworkDiscoveryService(
            int discoveryPort,
            long entryTtlMs,
            UUID localNodeId,
            BiConsumer<Packet, InetAddress> onPacketReceived,
            Consumer<String> eventLogger
    ) {
        if (discoveryPort < 1 || discoveryPort > 65535) {
            throw new IllegalArgumentException("discoveryPort must be in 1..65535");
        }
        this.discoveryPort = discoveryPort;
        this.entryTtlMs = Math.max(1_000L, entryTtlMs);
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId must not be null");
        this.onPacketReceived = Objects.requireNonNull(onPacketReceived, "onPacketReceived must not be null");
        this.eventLogger = Objects.requireNonNull(eventLogger, "eventLogger must not be null");
    }

    public NetworkDiscoveryService(
            int discoveryPort,
            UUID localNodeId,
            BiConsumer<Packet, InetAddress> onPacketReceived,
            Consumer<String> eventLogger
    ) {
        this(discoveryPort, DEFAULT_ENTRY_TTL_MS, localNodeId, onPacketReceived, eventLogger);
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }
        MulticastSocket ms = new MulticastSocket(null);
        ms.setReuseAddress(true);
        ms.setBroadcast(true);
        ms.bind(new InetSocketAddress("0.0.0.0", discoveryPort));

        joinMulticastGroupsBestEffort(ms);

        this.discoverySocket = ms;
        this.running.set(true);
        this.listenerThread = new Thread(this::listenLoop, "p2p-net-discovery-" + localNodeId.toString().substring(0, 8));
        this.listenerThread.setDaemon(true);
        this.listenerThread.start();
    }

    public int discoveryPort() {
        return discoveryPort;
    }

    public boolean isRunning() {
        return running.get();
    }

    /**
     * Broadcasts a discovery packet (NET_DISCOVER_REQ or NET_ANNOUNCE) across multicast,
     * LAN subnet broadcasts, and local loopback broadcast.
     */
    public void multicastAndBroadcast(Packet packet) {
        MulticastSocket s = this.discoverySocket;
        if (!running.get() || s == null || s.isClosed()) {
            return;
        }
        byte[] payload = WireCodec.encode(packet);
        for (InetSocketAddress target : resolveDiscoveryTargets()) {
            try {
                s.send(new DatagramPacket(payload, payload.length, target));
            } catch (IOException ignored) {
                // Individual interface targets may be unreachable in restricted networks
            }
        }
    }

    /**
     * Records a validated NET_ANNOUNCE packet observed either on the multicast/broadcast
     * discovery socket or via direct unicast reply.
     */
    public boolean recordAnnouncement(Packet announce, InetAddress sourceIp) {
        if (announce.type() != PacketType.NET_ANNOUNCE || announce.senderId().equals(localNodeId)) {
            return false;
        }
        long now = System.currentTimeMillis();
        PeerEndpoint endpoint = new PeerEndpoint(
                announce.senderId(),
                announce.senderNickname(),
                sourceIp.getHostAddress(),
                announce.senderListenPort()
        );
        final boolean[] isNewNetworkOrNode = {false};
        announcementsByNode.compute(announce.senderId(), (id, prev) -> {
            if (prev == null || !prev.networkName().equals(announce.networkName())) {
                isNewNetworkOrNode[0] = true;
            }
            return new ObservedAnnouncement(
                    announce.networkName(),
                    endpoint,
                    Math.max(1, announce.networkNodeCount()),
                    Math.max(0, announce.networkItemCount()),
                    now
            );
        });
        return isNewNetworkOrNode[0];
    }

    public void removeNode(UUID nodeId) {
        announcementsByNode.remove(nodeId);
    }

    public List<DiscoveredNetwork> discoveredNetworks() {
        long cutoff = System.currentTimeMillis() - entryTtlMs;
        announcementsByNode.entrySet().removeIf(e -> e.getValue().seenAtMs() < cutoff);

        Map<String, List<ObservedAnnouncement>> grouped = new ConcurrentHashMap<>();
        for (ObservedAnnouncement obs : announcementsByNode.values()) {
            grouped.computeIfAbsent(obs.networkName(), k -> new ArrayList<>()).add(obs);
        }

        List<DiscoveredNetwork> result = new ArrayList<>(grouped.size());
        for (Map.Entry<String, List<ObservedAnnouncement>> entry : grouped.entrySet()) {
            List<ObservedAnnouncement> nodes = entry.getValue();
            nodes.sort(Comparator.comparingLong(ObservedAnnouncement::seenAtMs).reversed());

            List<PeerEndpoint> seeds = new ArrayList<>(nodes.size());
            int maxReportedNodes = nodes.size();
            int maxItems = 0;
            long latestSeen = 0L;
            for (ObservedAnnouncement n : nodes) {
                seeds.add(n.endpoint());
                maxReportedNodes = Math.max(maxReportedNodes, n.reportedNodeCount());
                maxItems = Math.max(maxItems, n.reportedItemCount());
                latestSeen = Math.max(latestSeen, n.seenAtMs());
            }
            result.add(new DiscoveredNetwork(
                    entry.getKey(),
                    seeds,
                    maxReportedNodes,
                    maxItems,
                    latestSeen
            ));
        }
        result.sort(Comparator.comparing(DiscoveredNetwork::networkName));
        return List.copyOf(result);
    }

    public Optional<DiscoveredNetwork> findNetwork(String networkName) {
        if (networkName == null || networkName.isBlank()) {
            return Optional.empty();
        }
        String target = networkName.trim();
        for (DiscoveredNetwork net : discoveredNetworks()) {
            if (net.networkName().equalsIgnoreCase(target)) {
                return Optional.of(net);
            }
        }
        return Optional.empty();
    }

    @Override
    public synchronized void close() {
        if (!running.getAndSet(false)) {
            return;
        }
        if (discoverySocket != null && !discoverySocket.isClosed()) {
            discoverySocket.close();
        }
    }

    private void listenLoop() {
        byte[] buf = new byte[WireCodec.MAX_DATAGRAM_BYTES];
        while (running.get()) {
            DatagramPacket dgram = new DatagramPacket(buf, buf.length);
            try {
                discoverySocket.receive(dgram);
            } catch (SocketException se) {
                if (!running.get()) {
                    break;
                }
                continue;
            } catch (IOException ioe) {
                continue;
            }

            InetAddress src = dgram.getAddress();
            if (src == null) {
                continue;
            }

            try {
                Packet pkt = WireCodec.decode(dgram.getData(), dgram.getOffset(), dgram.getLength());
                if (pkt.senderId().equals(localNodeId)) {
                    continue;
                }
                onPacketReceived.accept(pkt, src);
            } catch (MalformedPacketException mpe) {
                eventLogger.accept("Ignored malformed discovery packet from "
                        + src.getHostAddress() + ":" + dgram.getPort() + " — " + mpe.getMessage());
            } catch (RuntimeException ignored) {
            }
        }
    }

    private void joinMulticastGroupsBestEffort(MulticastSocket ms) {
        try {
            InetAddress groupIp = InetAddress.getByName(MULTICAST_GROUP_IP);
            InetSocketAddress groupAddr = new InetSocketAddress(groupIp, discoveryPort);
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces == null) {
                return;
            }
            while (interfaces.hasMoreElements()) {
                NetworkInterface nif = interfaces.nextElement();
                try {
                    if (nif.isUp() && nif.supportsMulticast()) {
                        ms.joinGroup(groupAddr, nif);
                    }
                } catch (IOException ignored) {
                    // Skip interfaces that reject IPv4 multicast membership
                }
            }
        } catch (IOException ignored) {
        }
    }

    private Set<InetSocketAddress> resolveDiscoveryTargets() {
        Set<InetSocketAddress> targets = new LinkedHashSet<>();
        targets.add(new InetSocketAddress(MULTICAST_GROUP_IP, discoveryPort));
        targets.add(new InetSocketAddress("127.255.255.255", discoveryPort));
        targets.add(new InetSocketAddress("255.255.255.255", discoveryPort));

        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces != null) {
                while (interfaces.hasMoreElements()) {
                    NetworkInterface nif = interfaces.nextElement();
                    if (!nif.isUp()) {
                        continue;
                    }
                    for (InterfaceAddress ia : nif.getInterfaceAddresses()) {
                        InetAddress bcast = ia.getBroadcast();
                        if (bcast instanceof Inet4Address) {
                            targets.add(new InetSocketAddress(bcast, discoveryPort));
                        }
                    }
                }
            }
        } catch (SocketException ignored) {
        }
        return targets;
    }
}
