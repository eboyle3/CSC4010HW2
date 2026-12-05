package uk.ac.qub.csc4010.chat.node;

import uk.ac.qub.csc4010.chat.discovery.NetworkDiscoveryService;
import uk.ac.qub.csc4010.chat.protocol.Packet;

import java.util.Objects;

/**
 * Configuration parameters for a P2P ChatNode instance.
 */
public record NodeConfig(
        String bindHost,
        int listenPort,
        String advertiseHost,
        String nickname,
        String networkName,
        int discoveryPort,
        long heartbeatIntervalMs,
        long peerTimeoutMs,
        long ackRetryIntervalMs,
        int maxRetries,
        long peerDiscoveryIntervalMs,
        long networkBeaconIntervalMs
) {
    public NodeConfig {
        bindHost = (bindHost == null || bindHost.isBlank()) ? "0.0.0.0" : bindHost.trim();
        if (listenPort < 0 || listenPort > 65535) {
            throw new IllegalArgumentException("listenPort must be in 0..65535");
        }
        advertiseHost = (advertiseHost == null || advertiseHost.isBlank()) ? null : advertiseHost.trim();
        Objects.requireNonNull(nickname, "nickname must not be null");
        nickname = nickname.trim();
        if (nickname.isEmpty()) {
            throw new IllegalArgumentException("nickname must not be blank");
        }
        networkName = (networkName == null || networkName.isBlank()) ? Packet.DEFAULT_NETWORK : networkName.trim();
        if (discoveryPort < 0 || discoveryPort > 65535) {
            throw new IllegalArgumentException("discoveryPort must be in 0..65535 (0 disables LAN network discovery)");
        }
        if (heartbeatIntervalMs < 50) {
            throw new IllegalArgumentException("heartbeatIntervalMs too small");
        }
        if (peerTimeoutMs <= heartbeatIntervalMs) {
            throw new IllegalArgumentException("peerTimeoutMs must exceed heartbeatIntervalMs");
        }
        if (ackRetryIntervalMs < 20) {
            throw new IllegalArgumentException("ackRetryIntervalMs too small");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be non-negative");
        }
        if (peerDiscoveryIntervalMs < 50) {
            throw new IllegalArgumentException("peerDiscoveryIntervalMs too small");
        }
        if (networkBeaconIntervalMs < 100) {
            throw new IllegalArgumentException("networkBeaconIntervalMs too small");
        }
    }

    public NodeConfig(
            String bindHost,
            int listenPort,
            String advertiseHost,
            String nickname,
            long heartbeatIntervalMs,
            long peerTimeoutMs,
            long ackRetryIntervalMs,
            int maxRetries
    ) {
        this(
                bindHost,
                listenPort,
                advertiseHost,
                nickname,
                Packet.DEFAULT_NETWORK,
                0,
                heartbeatIntervalMs,
                peerTimeoutMs,
                ackRetryIntervalMs,
                maxRetries,
                Math.max(100L, heartbeatIntervalMs),
                1_000L
        );
    }

    public static NodeConfig defaults(String bindHost, int listenPort, String advertiseHost, String nickname) {
        return defaults(
                bindHost,
                listenPort,
                advertiseHost,
                nickname,
                Packet.DEFAULT_NETWORK,
                NetworkDiscoveryService.DEFAULT_DISCOVERY_PORT
        );
    }

    public static NodeConfig defaults(
            String bindHost,
            int listenPort,
            String advertiseHost,
            String nickname,
            String networkName,
            int discoveryPort
    ) {
        return new NodeConfig(
                bindHost,
                listenPort,
                advertiseHost,
                nickname,
                networkName,
                discoveryPort,
                1_500L,
                5_000L,
                500L,
                5,
                2_500L,
                3_000L
        );
    }
}
