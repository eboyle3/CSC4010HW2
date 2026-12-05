package uk.ac.qub.csc4010.chat.model;

import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.UUID;

/**
 * Tracks a known active peer in the P2P chat network.
 */
public final class PeerInfo {
    private final UUID nodeId;
    private volatile String nickname;
    private volatile InetSocketAddress address;
    private volatile long lastSeenMs;

    public PeerInfo(UUID nodeId, String nickname, InetSocketAddress address, long lastSeenMs) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId must not be null");
        this.nickname = Objects.requireNonNull(nickname, "nickname must not be null");
        this.address = Objects.requireNonNull(address, "address must not be null");
        this.lastSeenMs = lastSeenMs;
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

    public InetSocketAddress address() {
        return address;
    }

    public long lastSeenMs() {
        return lastSeenMs;
    }

    public void update(String nickname, InetSocketAddress address, long seenAtMs) {
        if (nickname != null && !nickname.isBlank()) {
            this.nickname = nickname;
        }
        if (address != null) {
            this.address = address;
        }
        this.lastSeenMs = Math.max(this.lastSeenMs, seenAtMs);
    }

    public void markSeen(long seenAtMs) {
        this.lastSeenMs = Math.max(this.lastSeenMs, seenAtMs);
    }

    @Override
    public String toString() {
        return nickname + " (" + shortNodeId() + ") @ " + address.getHostString() + ":" + address.getPort();
    }
}
