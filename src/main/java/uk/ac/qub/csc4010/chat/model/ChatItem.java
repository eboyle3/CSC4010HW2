package uk.ac.qub.csc4010.chat.model;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable chat data item distributed across all peer nodes.
 * Total ordering is strictly defined by (lamportTimestamp, originNodeId, itemId)
 * so every synchronised node computes the exact same order and item indexes.
 */
public record ChatItem(
        UUID itemId,
        UUID originNodeId,
        String originNickname,
        long lamportTimestamp,
        long wallTimeMs,
        ItemType type,
        String content,
        String topic,
        Priority priority,
        UserStatus status
) implements Comparable<ChatItem> {

    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public ChatItem {
        Objects.requireNonNull(itemId, "itemId must not be null");
        Objects.requireNonNull(originNodeId, "originNodeId must not be null");
        Objects.requireNonNull(originNickname, "originNickname must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(content, "content must not be null");
        topic = topic == null ? "" : topic.trim();
        priority = priority == null ? Priority.NORMAL : priority;
        if (type == ItemType.STATUS && status == null) {
            throw new IllegalArgumentException("STATUS item requires a UserStatus value");
        }
    }

    public static ChatItem text(UUID originNodeId, String originNickname, long lamport, String content) {
        return new ChatItem(
                UUID.randomUUID(),
                originNodeId,
                originNickname,
                lamport,
                System.currentTimeMillis(),
                ItemType.TEXT,
                content,
                "",
                Priority.NORMAL,
                null
        );
    }

    public static ChatItem tagged(
            UUID originNodeId,
            String originNickname,
            long lamport,
            String topic,
            Priority priority,
            String content
    ) {
        String normalizedTopic = (topic == null || topic.isBlank()) ? "general" : topic.trim();
        return new ChatItem(
                UUID.randomUUID(),
                originNodeId,
                originNickname,
                lamport,
                System.currentTimeMillis(),
                ItemType.TAGGED,
                content,
                normalizedTopic,
                priority == null ? Priority.NORMAL : priority,
                null
        );
    }

    public static ChatItem statusUpdate(
            UUID originNodeId,
            String originNickname,
            long lamport,
            UserStatus status,
            String statusNote
    ) {
        return new ChatItem(
                UUID.randomUUID(),
                originNodeId,
                originNickname,
                lamport,
                System.currentTimeMillis(),
                ItemType.STATUS,
                statusNote == null ? "" : statusNote.trim(),
                "",
                Priority.NORMAL,
                Objects.requireNonNull(status, "status must not be null")
        );
    }

    @Override
    public int compareTo(ChatItem other) {
        int cmp = Long.compare(this.lamportTimestamp, other.lamportTimestamp);
        if (cmp != 0) {
            return cmp;
        }
        cmp = this.originNodeId.toString().compareTo(other.originNodeId.toString());
        if (cmp != 0) {
            return cmp;
        }
        return this.itemId.toString().compareTo(other.itemId.toString());
    }

    public String shortItemId() {
        return itemId.toString().substring(0, 8);
    }

    public String shortNodeId() {
        return originNodeId.toString().substring(0, 8);
    }

    public String formattedTime() {
        return TIME_FMT.format(Instant.ofEpochMilli(wallTimeMs));
    }

    public String formatBody() {
        return switch (type) {
            case TEXT -> content;
            case TAGGED -> "[" + topic + " | " + priority + "] " + content;
            case STATUS -> "<STATUS: " + status + ">" + (content.isEmpty() ? "" : " " + content);
        };
    }

    public boolean matchesQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return true;
        }
        String q = rawQuery.trim().toLowerCase(Locale.ROOT);
        return content.toLowerCase(Locale.ROOT).contains(q)
                || originNickname.toLowerCase(Locale.ROOT).contains(q)
                || topic.toLowerCase(Locale.ROOT).contains(q)
                || type.name().toLowerCase(Locale.ROOT).contains(q)
                || priority.name().toLowerCase(Locale.ROOT).contains(q)
                || (status != null && status.name().toLowerCase(Locale.ROOT).contains(q))
                || itemId.toString().toLowerCase(Locale.ROOT).contains(q)
                || originNodeId.toString().toLowerCase(Locale.ROOT).contains(q);
    }
}
