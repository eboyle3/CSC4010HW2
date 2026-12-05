package uk.ac.qub.csc4010.chat;

import org.junit.jupiter.api.Test;
import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.ItemType;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;
import uk.ac.qub.csc4010.chat.protocol.MalformedPacketException;
import uk.ac.qub.csc4010.chat.protocol.Packet;
import uk.ac.qub.csc4010.chat.protocol.PacketType;
import uk.ac.qub.csc4010.chat.protocol.WireCodec;
import uk.ac.qub.csc4010.chat.store.DataStore;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WireCodecAndStoreTest {

    @Test
    void deterministicOrderingAndConsistentIndexesRegardlessOfArrivalOrder() {
        UUID nodeA = UUID.fromString("00000000-0000-0000-0000-000000000001");
        UUID nodeB = UUID.fromString("00000000-0000-0000-0000-000000000002");

        ChatItem m1 = new ChatItem(
                UUID.randomUUID(), nodeB, "Bob", 5L, 1000L,
                ItemType.TEXT, "Tie high nodeId", "", Priority.NORMAL, null
        );
        ChatItem m2 = new ChatItem(
                UUID.randomUUID(), nodeA, "Alice", 5L, 1005L,
                ItemType.TAGGED, "Tie low nodeId", "ops", Priority.URGENT, null
        );
        ChatItem m3 = new ChatItem(
                UUID.randomUUID(), nodeB, "Bob", 2L, 900L,
                ItemType.STATUS, "Working on lab", "", Priority.NORMAL, UserStatus.BUSY
        );

        DataStore store1 = new DataStore();
        assertTrue(store1.add(m1));
        assertTrue(store1.add(m2));
        assertTrue(store1.add(m3));
        assertFalse(store1.add(m1), "Duplicate item UUID must be ignored");

        DataStore store2 = new DataStore();
        assertTrue(store2.add(m3));
        assertTrue(store2.add(m1));
        assertTrue(store2.add(m2));

        List<IndexedChatItem> idx1 = store1.getIndexedItems();
        List<IndexedChatItem> idx2 = store2.getIndexedItems();
        assertEquals(idx1, idx2, "All nodes must compute identical ordering and indexes");
        assertEquals(3, idx1.size());
        assertEquals(m3.itemId(), idx1.get(0).item().itemId());
        assertEquals(m2.itemId(), idx1.get(1).item().itemId());
        assertEquals(m1.itemId(), idx1.get(2).item().itemId());

        // Verify retrieval by index, UUID prefix, and search
        assertEquals(m2.itemId(), store1.getByIndex(2).orElseThrow().item().itemId());
        assertEquals(m3.itemId(), store1.getByIdOrPrefix(m3.shortItemId()).orElseThrow().item().itemId());
        assertEquals(1, store1.search("URGENT").size());
        assertEquals(2, store1.search("URGENT").get(0).index());
        assertEquals(1, store1.search("BUSY").size());
    }

    @Test
    void wireCodecRoundTripsSpecialCharactersAndComplexTypes() throws MalformedPacketException {
        UUID sender = UUID.randomUUID();
        ChatItem tagged = ChatItem.tagged(
                sender, "Alice=Admin", 42L, "alerts", Priority.HIGH,
                "Line1\\path\nLine2=value\r\nLine3"
        );
        Packet original = Packet.dataItem(sender, "Alice=Admin", 5555, 43L, tagged);

        byte[] encoded = WireCodec.encode(original);
        Packet decoded = WireCodec.decode(encoded, 0, encoded.length);

        assertEquals(PacketType.DATA_ITEM, decoded.type());
        assertEquals(original.packetId(), decoded.packetId());
        assertEquals(tagged, decoded.chatItem());
    }

    @Test
    void wireCodecRejectsMalformedPacketsGracefully() {
        assertThrows(MalformedPacketException.class, () -> WireCodec.decode(new byte[0], 0, 0));

        byte[] wrongHeader = "HTTP/1.1 200 OK\nfoo=bar\n".getBytes(StandardCharsets.UTF_8);
        assertThrows(MalformedPacketException.class, () -> WireCodec.decode(wrongHeader, 0, wrongHeader.length));

        byte[] binaryGarbage = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x0A, (byte) 0x80, 0x00};
        assertThrows(MalformedPacketException.class, () -> WireCodec.decode(binaryGarbage, 0, binaryGarbage.length));

        Packet hb = Packet.heartbeat(UUID.randomUUID(), "Peer1", 5000, 1L);
        byte[] corrupted = WireCodec.encode(hb);
        corrupted[corrupted.length - 3] ^= 0x3F;
        assertThrows(MalformedPacketException.class, () -> WireCodec.decode(corrupted, 0, corrupted.length));
    }
}
