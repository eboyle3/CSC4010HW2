package uk.ac.qub.csc4010.chat.model;

/**
 * Pairs a ChatItem with its 1-based deterministic network index.
 */
public record IndexedChatItem(int index, ChatItem item) {

    public String formatLine() {
        return String.format(
                "#%d [%s | L:%d | id:%s] %s (%s): %s",
                index,
                item.formattedTime(),
                item.lamportTimestamp(),
                item.shortItemId(),
                item.originNickname(),
                item.shortNodeId(),
                item.formatBody()
        );
    }
}
