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
        UUID senderId,
        String senderNickname,
        int senderListenPort,
        long lamportClock,
        boolean ackRequired,
        UUID ackTargetPacketId,
        ChatItem chatItem,
        List<PeerEndpoint> peers,
        PeerEndpoint announcedPeer
) {
    public Packet {
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(packetId, "packetId must not be null");
        Objects.requireNonNull(senderId, "senderId must not be null");
        Objects.requireNonNull(senderNickname, "senderNickname must not be null");
        if (senderListenPort < 1 || senderListenPort > 65535) {
            throw new IllegalArgumentException("Invalid senderListenPort: " + senderListenPort);
        }
        if (lamportClock < 0) {
            throw new IllegalArgumentException("Negative lamportClock: " + lamportClock);
        }
        peers = peers == null ? List.of() : List.copyOf(peers);
    }

    public static Packet joinRequest(UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.JOIN_REQ,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null
        );
    }

    public static Packet welcome(
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            List<PeerEndpoint> peers
    ) {
        return new Packet(
                PacketType.WELCOME,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                null,
                peers,
                null
        );
    }

    public static Packet peerJoined(
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            PeerEndpoint announcedPeer
    ) {
        return new Packet(
                PacketType.PEER_JOINED,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                null,
                List.of(),
                Objects.requireNonNull(announcedPeer, "announcedPeer must not be null")
        );
    }

    public static Packet dataItem(
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            ChatItem item
    ) {
        return new Packet(
                PacketType.DATA_ITEM,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                true,
                null,
                Objects.requireNonNull(item, "item must not be null"),
                List.of(),
                null
        );
    }

    public static Packet ack(
            UUID senderId,
            String nickname,
            int listenPort,
            long lamport,
            UUID ackTargetPacketId
    ) {
        return new Packet(
                PacketType.ACK,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                Objects.requireNonNull(ackTargetPacketId, "ackTargetPacketId must not be null"),
                null,
                List.of(),
                null
        );
    }

    public static Packet heartbeat(UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.HEARTBEAT,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null
        );
    }

    public static Packet leave(UUID senderId, String nickname, int listenPort, long lamport) {
        return new Packet(
                PacketType.LEAVE,
                UUID.randomUUID(),
                senderId,
                nickname,
                listenPort,
                lamport,
                false,
                null,
                null,
                List.of(),
                null
        );
    }
}
