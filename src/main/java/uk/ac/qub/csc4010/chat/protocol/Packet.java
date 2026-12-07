package uk.ac.qub.csc4010.chat.protocol;

import uk.ac.qub.csc4010.chat.model.ChatItem;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Validated custom UDP middleware packet.
 */
public record Packet(
        PacketType type,
        UUID packetId,
        String networkName,
        UUID senderId,
        String senderNickname,
        int senderListenPort,
        long lamportClock,
        boolean ackRequired,
        UUID ackTargetPacketId,
        ChatItem chatItem,
        List<PeerEndpoint> peers,
        PeerEndpoint announcedPeer,
        int networkNodeCount,
        int networkItemCount
) {
    public static final String DEFAULT_NETWORK = "default";

    public Packet {
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(packetId, "packetId must not be null");
        networkName = (networkName == null || networkName.isBlank()) ? DEFAULT_NETWORK : networkName.trim();
        Objects.requireNonNull(senderId, "senderId must not be null");
        Objects.requireNonNull(senderNickname, "senderNickname must not be null");
        if (senderListenPort < 1 || senderListenPort > 65535) {
            throw new IllegalArgumentException("Invalid senderListenPort: " + senderListenPort);
        }
        if (lamportClock < 0) {
            throw new IllegalArgumentException("Negative lamportClock: " + lamportClock);
        }
        if (networkNodeCount < 0 || networkItemCount < 0) {
            throw new IllegalArgumentException("Negative network summary count");
        }
        peers = peers == null ? List.of() : List.copyOf(peers);
    }

    public static Packet joinRequest(UUID senderId, String nickname, int listenPort, long lamport) {
        return joinRequest(DEFAULT_NETWORK, senderId, nickname, listenPort, lamport);
    }

    public static Packet joinRequest(String networkName, UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.JOIN_REQ,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet welcome(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            List<PeerEndpoint> peers
    ) {
        return new Packet(
                PacketType.WELCOME,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                null,
                peers,
                null,
                0,
                0
        );
    }

    public static Packet peerJoined(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            PeerEndpoint announcedPeer
    ) {
        return new Packet(
                PacketType.PEER_JOINED,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                null,
                List.of(),
                Objects.requireNonNull(announcedPeer, "announcedPeer must not be null"),
                0,
                0
        );
    }

    public static Packet peerList(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            List<PeerEndpoint> peers
    ) {
        return new Packet(
                PacketType.PEER_LIST,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                peers,
                null,
                0,
                0
        );
    }

    public static Packet syncRequest(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport
    ) {
        return new Packet(
                PacketType.SYNC_REQ,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet dataItem(
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            ChatItem item
    ) {
        return dataItem(DEFAULT_NETWORK, senderId, nickname, listenPort, lamport, item);
    }

    public static Packet dataItem(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            ChatItem item
    ) {
        return new Packet(
                PacketType.DATA_ITEM,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                Objects.requireNonNull(item, "item must not be null"),
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet ack(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            UUID ackTargetPacketId
    ) {
        return new Packet(
                PacketType.ACK,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                Objects.requireNonNull(ackTargetPacketId, "ackTargetPacketId must not be null"),
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet heartbeat(UUID senderId, String nickname, int listenPort, long lamport) {
        return heartbeat(DEFAULT_NETWORK, senderId, nickname, listenPort, lamport);
    }

    public static Packet heartbeat(String networkName, UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.HEARTBEAT,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet leave(String networkName, UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.LEAVE,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet netDiscoverRequest(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport
    ) {
        return new Packet(
                PacketType.NET_DISCOVER_REQ,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null,
                0,
                0
        );
    }

    public static Packet netAnnounce(
            String networkName,
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            int networkNodeCount,
            int networkItemCount
    ) {
        return new Packet(
                PacketType.NET_ANNOUNCE,
                UUID.randomUUID(),
                networkName,
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null,
                networkNodeCount,
                networkItemCount
        );
    }
}
