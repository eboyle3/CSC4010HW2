package uk.ac.qub.csc4010.chat.protocol;

import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.UUID;

/**
 * Wire representation of a peer endpoint shared during the join handshake.
 */
public record PeerEndpoint(UUID nodeId, String nickname, String host, int port) {
    public PeerEndpoint {
        Objects.requireNonNull(nodeId, "nodeId must not be null");
        Objects.requireNonNull(nickname, "nickname must not be null");
        Objects.requireNonNull(host, "host must not be null");
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Invalid port: " + port);
        }
    }

    public InetSocketAddress toSocketAddress() {
        return new InetSocketAddress(host, port);
    }
}
