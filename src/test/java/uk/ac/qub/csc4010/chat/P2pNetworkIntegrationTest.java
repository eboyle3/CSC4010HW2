package uk.ac.qub.csc4010.chat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;
import uk.ac.qub.csc4010.chat.net.FailureSimulator;
import uk.ac.qub.csc4010.chat.node.ChatNode;
import uk.ac.qub.csc4010.chat.node.NodeConfig;

import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class P2pNetworkIntegrationTest {

    private final List<ChatNode> activeNodes = new ArrayList<>();

    private ChatNode createFastNode(String nickname, FailureSimulator sim) throws SocketException {
        NodeConfig cfg = new NodeConfig("127.0.0.1", 0, "127.0.0.1", nickname, 150L, 550L, 80L, 8);
        ChatNode node = new ChatNode(cfg, sim);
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
    void multiNodeMeshSynchronisesHistoryOrderingComplexItemsAndSurvivesBootstrapCrash() throws Exception {
        ChatNode n1 = createFastNode("Alice", new FailureSimulator());
        ChatNode n2 = createFastNode("Alice", new FailureSimulator()); // Duplicate friendly nickname allowed!
        assertNotEquals(n1.nodeId(), n2.nodeId(), "Node IDs must be globally unique even with identical nicknames");

        n2.joinPeer("127.0.0.1", n1.listenPort());
        awaitCondition(() -> n1.activePeers().size() == 1 && n2.activePeers().size() == 1, 3_000);

        // Send plain text, tagged/categorised, and status update items before n3 joins
        n1.sendTextMessage("Hello from node 1");
        n2.sendTaggedMessage("deployment", Priority.HIGH, "Deploying UDP build");
        n1.sendStatusUpdate(UserStatus.BUSY, "Running integration demo");

        awaitCondition(() -> n1.dataStore().size() == 3 && n2.dataStore().size() == 3, 3_000);

        // Late-joining node n3 joins via n1 and must discover n2 AND receive all 3 existing items
        ChatNode n3 = createFastNode("Charlie", new FailureSimulator());
        n3.joinPeer("127.0.0.1", n1.listenPort());

        awaitCondition(() ->
                n1.activePeers().size() == 2
                        && n2.activePeers().size() == 2
                        && n3.activePeers().size() == 2
                        && n3.dataStore().size() == 3,
                4_000
        );

        assertEquals(n1.indexedItems(), n2.indexedItems());
        assertEquals(n1.indexedItems(), n3.indexedItems());

        // True P2P resilience: abruptly crash bootstrap node n1 (no LEAVE sent!)
        n1.simulateCrash();

        // Remaining nodes n2 and n3 must detect n1's unexpected crash via heartbeat timeout
        awaitCondition(() -> n2.activePeers().size() == 1 && n3.activePeers().size() == 1, 3_000);

        // Remaining mesh continues operating and a new node n4 can still join via n3 and get full history
        n3.sendTextMessage("Mesh still alive after bootstrap crash");
        awaitCondition(() -> n2.dataStore().size() == 4 && n3.dataStore().size() == 4, 3_000);

        ChatNode n4 = createFastNode("Dana", new FailureSimulator());
        n4.joinPeer("127.0.0.1", n3.listenPort());
        awaitCondition(() -> n4.dataStore().size() == 4 && n4.activePeers().size() == 2, 4_000);

        List<IndexedChatItem> items2 = n2.indexedItems();
        List<IndexedChatItem> items3 = n3.indexedItems();
        List<IndexedChatItem> items4 = n4.indexedItems();
        assertEquals(items2, items3);
        assertEquals(items3, items4);
    }

    @Test
    void handlesGracefulLeaveMalformedPacketsLossyLinksAndRobotChat() throws Exception {
        ChatNode n1 = createFastNode("RobotHost", new FailureSimulator(0.25, 15, false));
        ChatNode n2 = createFastNode("Observer", new FailureSimulator(0.25, 15, false));

        n2.joinPeer("127.0.0.1", n1.listenPort());
        awaitCondition(() -> n1.activePeers().size() == 1 && n2.activePeers().size() == 1, 4_000);

        // Inject all flavours of malformed packets over live UDP sockets
        n1.injectMalformedPacketToPeers("corrupt-crc");
        n1.injectMalformedPacketToPeers("bad-header");
        n1.injectMalformedPacketToPeers("truncated");
        n1.injectMalformedPacketToPeers("binary");

        // Disable artificial drop on n2 check so we verify malformed counter deterministically
        n1.failureSimulator().setDropRate(0.0);
        n1.injectMalformedPacketToPeers("corrupt-crc");
        awaitCondition(() -> n2.malformedPacketsRejected() >= 1, 2_000);

        // Enable 20% packet loss again and run automated robot chat
        n1.failureSimulator().setDropRate(0.20);
        n1.startRobot(120L);
        awaitCondition(() -> n2.dataStore().size() >= 3, 4_000);
        n1.stopRobot();

        awaitCondition(() -> n1.dataStore().size() == n2.dataStore().size(), 3_000);
        assertEquals(n1.indexedItems(), n2.indexedItems());

        // Graceful disconnect removes peer immediately via LEAVE packet
        n1.close();
        awaitCondition(() -> n2.activePeers().isEmpty(), 1_000);
        assertTrue(n2.isRunning(), "Peer node must remain healthy after remote node leaves");
    }

    @Test
    void nodeCanClearLocalCopyAndRebuildChatDataFromNetworkPeers() throws Exception {
        ChatNode n1 = createFastNode("Alice", new FailureSimulator());
        ChatNode n2 = createFastNode("Bob", new FailureSimulator());
        ChatNode n3 = createFastNode("Charlie", new FailureSimulator());

        n2.joinPeer("127.0.0.1", n1.listenPort());
        n3.joinPeer("127.0.0.1", n1.listenPort());
        awaitCondition(() ->
                n1.activePeers().size() == 2
                        && n2.activePeers().size() == 2
                        && n3.activePeers().size() == 2,
                3_000
        );

        n1.sendTextMessage("First distributed message");
        n2.sendTaggedMessage("storage", Priority.URGENT, "Item authored by Bob before Bob clears store");
        n3.sendStatusUpdate(UserStatus.ONLINE, "Ready to serve rebuilds");

        awaitCondition(() ->
                n1.dataStore().size() == 3
                        && n2.dataStore().size() == 3
                        && n3.dataStore().size() == 3,
                3_000
        );

        List<IndexedChatItem> expectedSnapshot = n1.indexedItems();

        // Step 1: Clear n2's local copy and verify it is empty while peers retain all data
        int removed = n2.clearLocalData();
        assertEquals(3, removed);
        assertEquals(0, n2.dataStore().size());
        assertEquals(3, n1.dataStore().size());

        // Step 2: Rebuild n2's store from network peers even under 20% UDP packet loss
        n2.failureSimulator().setDropRate(0.20);
        assertEquals(2, n2.rebuildFromNetwork());
        awaitCondition(() -> n2.dataStore().size() == 3, 3_000);
        assertEquals(expectedSnapshot, n2.indexedItems(), "Rebuilt store must match exact network order and indexes");

        // Also verify atomic 1-step clearAndRebuildFromNetwork() on n3
        n2.failureSimulator().setDropRate(0.0);
        assertEquals(2, n3.clearAndRebuildFromNetwork());
        awaitCondition(() -> n3.dataStore().size() == 3, 3_000);
        assertEquals(expectedSnapshot, n3.indexedItems());
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25L);
        }
        assertTrue(condition.getAsBoolean(), "Condition was not satisfied within " + timeoutMs + " ms");
    }
}
