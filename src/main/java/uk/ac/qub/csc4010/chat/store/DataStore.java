package uk.ac.qub.csc4010.chat.store;

import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Thread-safe, deduplicated, deterministically ordered store of network ChatItems.
 * Generates consistent 1-based indexes across all synchronised nodes.
 */
public final class DataStore {
    private final Map<UUID, ChatItem> byId = new HashMap<>();
    private final TreeSet<ChatItem> ordered = new TreeSet<>();

    /**
     * Adds an item if its unique itemId has not been seen yet.
     *
     * @return true if the item was newly added, false if already present.
     */
    public synchronized boolean add(ChatItem item) {
        if (item == null || byId.containsKey(item.itemId())) {
            return false;
        }
        byId.put(item.itemId(), item);
        ordered.add(item);
        return true;
    }

    public synchronized boolean contains(UUID itemId) {
        return byId.containsKey(itemId);
    }

    public synchronized int size() {
        return ordered.size();
    }

    /**
     * Removes all locally stored chat data items.
     *
     * @return number of items cleared from the local store.
     */
    public synchronized int clear() {
        int removed = ordered.size();
        byId.clear();
        ordered.clear();
        return removed;
    }

    public synchronized List<ChatItem> getAllItems() {
        return List.copyOf(ordered);
    }

    public synchronized List<IndexedChatItem> getIndexedItems() {
        List<IndexedChatItem> result = new ArrayList<>(ordered.size());
        int idx = 1;
        for (ChatItem item : ordered) {
            result.add(new IndexedChatItem(idx++, item));
        }
        return List.copyOf(result);
    }

    public synchronized Optional<IndexedChatItem> getByIndex(int oneBasedIndex) {
        if (oneBasedIndex < 1 || oneBasedIndex > ordered.size()) {
            return Optional.empty();
        }
        int idx = 1;
        for (ChatItem item : ordered) {
            if (idx == oneBasedIndex) {
                return Optional.of(new IndexedChatItem(idx, item));
            }
            idx++;
        }
        return Optional.empty();
    }

    public synchronized Optional<IndexedChatItem> getByIdOrPrefix(String idOrPrefix) {
        if (idOrPrefix == null || idOrPrefix.isBlank()) {
            return Optional.empty();
        }
        String normalized = idOrPrefix.trim().toLowerCase(Locale.ROOT);
        List<IndexedChatItem> matches = new ArrayList<>();
        int idx = 1;
        for (ChatItem item : ordered) {
            String fullId = item.itemId().toString().toLowerCase(Locale.ROOT);
            if (fullId.equals(normalized)) {
                return Optional.of(new IndexedChatItem(idx, item));
            }
            if (fullId.startsWith(normalized)) {
                matches.add(new IndexedChatItem(idx, item));
            }
            idx++;
        }
        return matches.size() == 1 ? Optional.of(matches.get(0)) : Optional.empty();
    }

    public synchronized List<IndexedChatItem> search(String query) {
        List<IndexedChatItem> all = getIndexedItems();
        if (query == null || query.isBlank()) {
            return all;
        }
        List<IndexedChatItem> matches = new ArrayList<>();
        for (IndexedChatItem indexed : all) {
            if (indexed.item().matchesQuery(query)) {
                matches.add(indexed);
            }
        }
        return List.copyOf(matches);
    }
}
