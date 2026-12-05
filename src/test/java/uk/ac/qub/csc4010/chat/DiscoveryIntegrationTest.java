package uk.ac.qub.csc4010.chat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import uk.ac.qub.csc4010.chat.discovery.DiscoveredNetwork;
import uk.ac.qub.csc4010.chat.node.ChatNode;
import uk.ac.qub.csc4010.chat.node.NodeConfig;

import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DiscoveryIntegrationTest {

    private final List<ChatNode> activeNodes = new ArrayList<>();

    private ChatNode startNode(String nickname, String networkName, int discoveryPort) throws SocketException {
        NodeConfig cfg = new NodeConfig(
                "0.0.0.0",
                0,
                "127.0.0.1",
                nickname,
                networkName,
                discoveryPort,
                150L,
                800L,
                80L,
                6,
                150L,
                250L
        );
        ChatNode node = new ChatNode(cfg);
        node.start();
        activeNodes.add(node);
        return node;
    }

    @AfterEach
    void tearDown() {
        for (ChatNode node : activeNodes) {
            node.close();
        }
        activeNodes.clear();
    }

    @Test
    void nodesAutomaticallyDiscoverTransitivePeersFromOtherNodesPeriodically() throws Exception {
        ChatNode n1 = startNode("NodeA", "mesh-net", 0);
        ChatNode n2 = startNode("NodeB", "mesh-net", 0);
        ChatNode n3 = startNode("NodeC", "mesh-net", 0);

        n1.sendTextMessage("Item created on A before mesh convergence");
        n3.sendTextMessage("Item created on C before mesh convergence");

        // Seed only a chain topology: n1 <-> n2 and n2 <-> n3 (n1 and n3 do NOT know each other)
        n1.registerDirectPeer(n2.nodeId(), n2.nickname(), "127.0.0.1", n2.listenPort());
        n2.registerDirectPeer(n1.nodeId(), n1.nickname(), "127.0.0.1", n1.listenPort());

        n2.registerDirectPeer(n3.nodeId(), n3.nickname(), "127.0.0.1", n3.listenPort());
        n3.registerDirectPeer(n2.nodeId(), n2.nickname(), "127.0.0.1", n2.listenPort());

        // Periodic PEER_LIST gossip through n2 must cause n1 and n3 to discover each other and sync items
        awaitCondition(() ->
                n1.activePeers().size() == 2
                        && n2.activePeers().size() == 2
                        && n3.activePeers().size() == 2
                        && n1.dataStore().size() == 2
                        && n3.dataStore().size() == 2,
                4_000
        );

        // Once n2 discovers/syncs or n1 broadcasts a new message, all 3 nodes share identical state
        n1.sendTextMessage("Broadcast across converged mesh");
        awaitCondition(() ->
                n1.dataStore().size() == 3
                        && n2.dataStore().size() >= 1
                        && n3.dataStore().size() == 3,
                3_000
        );
        assertEquals(n1.indexedItems(), n3.indexedItems());
    }

    @Test
    void discoversMultipleChatNetworksWithoutStarterDataAndJoinsSelectedNetwork() throws Exception {
        int testDiscoveryPort = ThreadLocalRandom.current().nextInt(55_000, 59_000);

        ChatNode alphaHost = startNode("AlphaLeader", "alpha-room", testDiscoveryPort);
        ChatNode betaHost = startNode("BetaLeader", "beta-room", testDiscoveryPort);

        alphaHost.sendTextMessage("Welcome to Alpha network");
        betaHost.sendTextMessage("Secret Beta network message");

        // Seeker starts with ZERO starter peer IP/port knowledge
        ChatNode seeker = startNode("Seeker", "default", testDiscoveryPort);
        seeker.scanForNetworks();

        awaitCondition(() -> {
            Set<String> names = seeker.discoveredNetworks().stream()
                    .map(DiscoveredNetwork::networkName)
                    .collect(Collectors.toSet());
            return names.contains("alpha-room") && names.contains("beta-room");
        }, 4_000);

        // Join 'alpha-room' purely by discovered network name (no IP/port supplied)
        assertTrue(seeker.joinDiscoveredNetwork("alpha-room"));

        awaitCondition(() ->
                "alpha-room".equals(seeker.networkName())
                        && seeker.activePeers().size() == 1
                        && seeker.dataStore().size() == 1,
                4_000
        );

        assertEquals(alphaHost.indexedItems(), seeker.indexedItems());
        assertEquals(0, betaHost.activePeers().size(), "Beta network must remain isolated from Alpha network");
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(30L);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not satisfied within " + timeoutMs + " ms");
    }
}
