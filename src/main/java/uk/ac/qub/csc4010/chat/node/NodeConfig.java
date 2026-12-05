package uk.ac.qub.csc4010.chat.node;

import java.util.Objects;

/**
 * Configuration parameters for a P2P ChatNode instance.
 */
public record NodeConfig(
        String bindHost,
        int listenPort,
        String advertiseHost,
        String nickname,
        long heartbeatIntervalMs,
        long peerTimeoutMs,
        long ackRetryIntervalMs,
        int maxRetries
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
    }

    public static NodeConfig defaults(String bindHost, int listenPort, String advertiseHost, String nickname) {
        return new NodeConfig(
                bindHost,
                listenPort,
                advertiseHost,
                nickname,
                1_500L,
                5_000L,
                500L,
                5
        );
    }
}
