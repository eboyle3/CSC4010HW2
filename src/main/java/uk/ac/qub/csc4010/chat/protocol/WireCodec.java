package uk.ac.qub.csc4010.chat.protocol;

import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.ItemType;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32;

/**
 * Encodes and strictly validates UDP datagram payloads for the P2P middleware.
 * Frame format:
 *   P2PCHAT/1|<crc32Hex>\n
 *   key=escapedValue\n
 *   ...
 */
public final class WireCodec {
    public static final String MAGIC_PREFIX = "P2PCHAT/1|";
    public static final int MAX_DATAGRAM_BYTES = 32_768;
    private static final int MAX_NICK_LENGTH = 64;
    private static final int MAX_CONTENT_LENGTH = 8_000;
    private static final int MAX_TOPIC_LENGTH = 64;

    private WireCodec() {
    }

    public static byte[] encode(Packet packet) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("type", packet.type().name());
        fields.put("packetId", packet.packetId().toString());
        fields.put("net", packet.networkName());
        fields.put("senderId", packet.senderId().toString());
        fields.put("senderNick", packet.senderNickname());
        fields.put("senderPort", Integer.toString(packet.senderListenPort()));
        fields.put("lamport", Long.toString(packet.lamportClock()));
        fields.put("ackReq", Boolean.toString(packet.ackRequired()));

        switch (packet.type()) {
            case ACK -> fields.put("ackTarget", packet.ackTargetPacketId().toString());
            case WELCOME, PEER_LIST -> {
                List<PeerEndpoint> peers = packet.peers();
                fields.put("peerCount", Integer.toString(peers.size()));
                for (int i = 0; i < peers.size(); i++) {
                    PeerEndpoint p = peers.get(i);
                    fields.put("peer." + i + ".id", p.nodeId().toString());
                    fields.put("peer." + i + ".nick", p.nickname());
                    fields.put("peer." + i + ".host", p.host());
                    fields.put("peer." + i + ".port", Integer.toString(p.port()));
                }
            }
            case NET_ANNOUNCE -> {
                fields.put("net.nodes", Integer.toString(packet.networkNodeCount()));
                fields.put("net.items", Integer.toString(packet.networkItemCount()));
            }
            case PEER_JOINED -> {
                PeerEndpoint p = packet.announcedPeer();
                fields.put("peer.id", p.nodeId().toString());
                fields.put("peer.nick", p.nickname());
                fields.put("peer.host", p.host());
                fields.put("peer.port", Integer.toString(p.port()));
            }
            case DATA_ITEM -> {
                ChatItem item = packet.chatItem();
                fields.put("item.id", item.itemId().toString());
                fields.put("item.originId", item.originNodeId().toString());
                fields.put("item.originNick", item.originNickname());
                fields.put("item.lamport", Long.toString(item.lamportTimestamp()));
                fields.put("item.wallTime", Long.toString(item.wallTimeMs()));
                fields.put("item.type", item.type().name());
                fields.put("item.content", item.content());
                fields.put("item.topic", item.topic());
                fields.put("item.priority", item.priority().name());
                if (item.status() != null) {
                    fields.put("item.status", item.status().name());
                }
            }
            case JOIN_REQ, SYNC_REQ, HEARTBEAT, LEAVE, NET_DISCOVER_REQ -> {
                // Header fields suffice
            }
        }

        StringBuilder bodyBuilder = new StringBuilder(256);
        for (Map.Entry<String, String> entry : fields.entrySet()) {
            bodyBuilder.append(entry.getKey())
                    .append('=')
                    .append(escape(entry.getValue()))
                    .append('\n');
        }

        byte[] bodyBytes = bodyBuilder.toString().getBytes(StandardCharsets.UTF_8);
        long crc = crc32(bodyBytes);
        byte[] headerBytes = (MAGIC_PREFIX + Long.toHexString(crc) + "\n").getBytes(StandardCharsets.UTF_8);

        byte[] full = new byte[headerBytes.length + bodyBytes.length];
        System.arraycopy(headerBytes, 0, full, 0, headerBytes.length);
        System.arraycopy(bodyBytes, 0, full, headerBytes.length, bodyBytes.length);
        return full;
    }

    public static Packet decode(byte[] data, int offset, int length) throws MalformedPacketException {
        if (data == null || length <= 0 || offset < 0 || offset + length > data.length) {
            throw new MalformedPacketException("Empty or out-of-bounds UDP datagram");
        }
        if (length > MAX_DATAGRAM_BYTES) {
            throw new MalformedPacketException("Datagram exceeds maximum size (" + length + " bytes)");
        }

        int newlineIdx = -1;
        for (int i = offset; i < offset + length; i++) {
            if (data[i] == (byte) '\n') {
                newlineIdx = i;
                break;
            }
        }
        if (newlineIdx < 0) {
            throw new MalformedPacketException("Missing protocol header newline");
        }

        String header = decodeStrictUtf8(data, offset, newlineIdx - offset);
        if (!header.startsWith(MAGIC_PREFIX)) {
            throw new MalformedPacketException("Unrecognised protocol magic header");
        }
        String crcHex = header.substring(MAGIC_PREFIX.length()).trim();
        if (crcHex.isEmpty() || crcHex.length() > 8) {
            throw new MalformedPacketException("Invalid CRC32 header token");
        }
        long expectedCrc;
        try {
            expectedCrc = Long.parseUnsignedLong(crcHex, 16);
        } catch (NumberFormatException e) {
            throw new MalformedPacketException("Malformed hexadecimal CRC32 checksum", e);
        }

        int bodyOffset = newlineIdx + 1;
        int bodyLength = (offset + length) - bodyOffset;
        if (bodyLength <= 0) {
            throw new MalformedPacketException("Empty packet body");
        }

        CRC32 crc32 = new CRC32();
        crc32.update(data, bodyOffset, bodyLength);
        if (crc32.getValue() != expectedCrc) {
            throw new MalformedPacketException(
                    "CRC32 checksum mismatch (expected " + crcHex + ", got " + Long.toHexString(crc32.getValue()) + ")"
            );
        }

        String body = decodeStrictUtf8(data, bodyOffset, bodyLength);
        Map<String, String> fields = parseFields(body);

        PacketType type = parseEnum(fields, "type", PacketType.class);
        UUID packetId = parseUuid(fields, "packetId");
        String networkName = fields.containsKey("net")
                ? requireNonBlank(fields, "net", MAX_TOPIC_LENGTH)
                : Packet.DEFAULT_NETWORK;
        UUID senderId = parseUuid(fields, "senderId");
        String senderNick = requireNonBlank(fields, "senderNick", MAX_NICK_LENGTH);
        int senderPort = parsePort(fields, "senderPort");
        long lamport = parseNonNegativeLong(fields, "lamport");
        boolean ackReq = parseBoolean(fields, "ackReq");

        UUID ackTarget = null;
        ChatItem chatItem = null;
        List<PeerEndpoint> peers = List.of();
        PeerEndpoint announcedPeer = null;
        int netNodes = 0;
        int netItems = 0;

        switch (type) {
            case ACK -> ackTarget = parseUuid(fields, "ackTarget");
            case WELCOME, PEER_LIST -> {
                int count = parseBoundedInt(fields, "peerCount", 0, 500);
                List<PeerEndpoint> parsedPeers = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    UUID pid = parseUuid(fields, "peer." + i + ".id");
                    String pnick = requireNonBlank(fields, "peer." + i + ".nick", MAX_NICK_LENGTH);
                    String phost = requireNonBlank(fields, "peer." + i + ".host", 255);
                    int pport = parsePort(fields, "peer." + i + ".port");
                    parsedPeers.add(new PeerEndpoint(pid, pnick, phost, pport));
                }
                peers = parsedPeers;
            }
            case NET_ANNOUNCE -> {
                netNodes = parseBoundedInt(fields, "net.nodes", 1, 100_000);
                netItems = parseBoundedInt(fields, "net.items", 0, 10_000_000);
            }
            case PEER_JOINED -> {
                UUID pid = parseUuid(fields, "peer.id");
                String pnick = requireNonBlank(fields, "peer.nick", MAX_NICK_LENGTH);
                String phost = requireNonBlank(fields, "peer.host", 255);
                int pport = parsePort(fields, "peer.port");
                announcedPeer = new PeerEndpoint(pid, pnick, phost, pport);
            }
            case DATA_ITEM -> {
                UUID itemId = parseUuid(fields, "item.id");
                UUID originId = parseUuid(fields, "item.originId");
                String originNick = requireNonBlank(fields, "item.originNick", MAX_NICK_LENGTH);
                long itemLamport = parseNonNegativeLong(fields, "item.lamport");
                long wallTime = parseNonNegativeLong(fields, "item.wallTime");
                ItemType itemType = parseEnum(fields, "item.type", ItemType.class);
                String content = requirePresent(fields, "item.content", MAX_CONTENT_LENGTH);
                String topic = fields.getOrDefault("item.topic", "");
                if (topic.length() > MAX_TOPIC_LENGTH) {
                    throw new MalformedPacketException("Field item.topic exceeds maximum length");
                }
                Priority priority = parseEnum(fields, "item.priority", Priority.class);
                UserStatus status = null;
                if (itemType == ItemType.STATUS) {
                    status = parseEnum(fields, "item.status", UserStatus.class);
                } else if (fields.containsKey("item.status")) {
                    status = parseEnum(fields, "item.status", UserStatus.class);
                }
                if (itemType == ItemType.TEXT && content.isBlank()) {
                    throw new MalformedPacketException("TEXT item content must not be blank");
                }
                if (itemType == ItemType.TAGGED && (topic.isBlank() || content.isBlank())) {
                    throw new MalformedPacketException("TAGGED item requires non-blank topic and content");
                }
                try {
                    chatItem = new ChatItem(
                            itemId,
                            originId,
                            originNick,
                            itemLamport,
                            wallTime,
                            itemType,
                            content,
                            topic,
                            priority,
                            status
                    );
                } catch (IllegalArgumentException e) {
                    throw new MalformedPacketException("Invalid ChatItem semantics: " + e.getMessage(), e);
                }
            }
            case JOIN_REQ, SYNC_REQ, HEARTBEAT, LEAVE, NET_DISCOVER_REQ -> {
                // Validated header fields are sufficient
            }
        }

        return new Packet(
                type,
                packetId,
                networkName,
                senderId,
                senderNick,
                senderPort,
                lamport,
                ackReq,
                ackTarget,
                chatItem,
                peers,
                announcedPeer,
                netNodes,
                netItems
        );
    }

    private static Map<String, String> parseFields(String body) throws MalformedPacketException {
        Map<String, String> map = new LinkedHashMap<>();
        int start = 0;
        int len = body.length();
        while (start < len) {
            int end = body.indexOf('\n', start);
            if (end < 0) {
                end = len;
            }
            String line = body.substring(start, end);
            start = end + 1;
            if (line.isEmpty()) {
                continue;
            }
            int eq = line.indexOf('=');
            if (eq <= 0) {
                throw new MalformedPacketException("Malformed key=value line in body");
            }
            String key = line.substring(0, eq);
            String val = unescape(line.substring(eq + 1));
            map.put(key, val);
        }
        if (map.isEmpty()) {
            throw new MalformedPacketException("No key=value fields found in packet body");
        }
        return map;
    }

    static String escape(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    static String unescape(String raw) throws MalformedPacketException {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '\\') {
                if (i + 1 >= raw.length()) {
                    throw new MalformedPacketException("Trailing escape backslash in field value");
                }
                char next = raw.charAt(++i);
                switch (next) {
                    case '\\' -> sb.append('\\');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    default -> throw new MalformedPacketException("Invalid escape sequence: \\" + next);
                }
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String decodeStrictUtf8(byte[] bytes, int offset, int length) throws MalformedPacketException {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            CharBuffer chars = decoder.decode(ByteBuffer.wrap(bytes, offset, length));
            return chars.toString();
        } catch (CharacterCodingException e) {
            throw new MalformedPacketException("Invalid UTF-8 byte sequence in datagram", e);
        }
    }

    private static long crc32(byte[] bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }

    private static String requirePresent(Map<String, String> fields, String key, int maxLen)
            throws MalformedPacketException {
        String v = fields.get(key);
        if (v == null) {
            throw new MalformedPacketException("Missing required field: " + key);
        }
        if (v.length() > maxLen) {
            throw new MalformedPacketException("Field exceeds maximum length: " + key);
        }
        return v;
    }

    private static String requireNonBlank(Map<String, String> fields, String key, int maxLen)
            throws MalformedPacketException {
        String v = requirePresent(fields, key, maxLen).trim();
        if (v.isEmpty()) {
            throw new MalformedPacketException("Blank required field: " + key);
        }
        return v;
    }

    private static UUID parseUuid(Map<String, String> fields, String key) throws MalformedPacketException {
        String raw = requireNonBlank(fields, key, 64);
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException e) {
            throw new MalformedPacketException("Invalid UUID in field " + key + ": " + raw, e);
        }
    }

    private static int parsePort(Map<String, String> fields, String key) throws MalformedPacketException {
        return parseBoundedInt(fields, key, 1, 65535);
    }

    private static int parseBoundedInt(Map<String, String> fields, String key, int min, int max)
            throws MalformedPacketException {
        String raw = requireNonBlank(fields, key, 16);
        try {
            int val = Integer.parseInt(raw);
            if (val < min || val > max) {
                throw new MalformedPacketException("Field " + key + " out of range [" + min + ".." + max + "]: " + val);
            }
            return val;
        } catch (NumberFormatException e) {
            throw new MalformedPacketException("Invalid integer in field " + key + ": " + raw, e);
        }
    }

    private static long parseNonNegativeLong(Map<String, String> fields, String key) throws MalformedPacketException {
        String raw = requireNonBlank(fields, key, 24);
        try {
            long val = Long.parseLong(raw);
            if (val < 0) {
                throw new MalformedPacketException("Negative value in field " + key + ": " + val);
            }
            return val;
        } catch (NumberFormatException e) {
            throw new MalformedPacketException("Invalid long in field " + key + ": " + raw, e);
        }
    }

    private static boolean parseBoolean(Map<String, String> fields, String key) throws MalformedPacketException {
        String raw = requireNonBlank(fields, key, 8);
        if ("true".equalsIgnoreCase(raw)) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw)) {
            return false;
        }
        throw new MalformedPacketException("Invalid boolean in field " + key + ": " + raw);
    }

    private static <E extends Enum<E>> E parseEnum(Map<String, String> fields, String key, Class<E> enumType)
            throws MalformedPacketException {
        String raw = requireNonBlank(fields, key, 32);
        try {
            return Enum.valueOf(enumType, raw);
        } catch (IllegalArgumentException e) {
            throw new MalformedPacketException("Unknown " + enumType.getSimpleName() + " in " + key + ": " + raw, e);
        }
    }
}
