package uk.ac.qub.csc4010.chat.discovery;

import uk.ac.qub.csc4010.chat.protocol.PeerEndpoint;

import java.util.List;
import java.util.Objects;

/**
 * Snapshot of a chat network discovered dynamically on the local host or LAN
 * without requiring any starter IP/port configuration.
 */
public record DiscoveredNetwork(
        String networkName,
        List<PeerEndpoint> seedNodes,
        int estimatedNodeCount,
        int maxObservedItemCount,
        long lastSeenMs
) {
    public DiscoveredNetwork {
        Objects.requireNonNull(networkName, "networkName must not be null");
        seedNodes = seedNodes == null ? List.of() : List.copyOf(seedNodes);
    }

    public PeerEndpoint primarySeed() {
        return seedNodes.isEmpty() ? null : seedNodes.get(0);
    }
}
