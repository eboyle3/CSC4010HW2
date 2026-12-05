package uk.ac.qub.csc4010.chat.node;

import uk.ac.qub.csc4010.chat.discovery.DiscoveredNetwork;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.PeerInfo;

import java.util.List;

/**
 * Observer callbacks fired by ChatNode when data items, peers, discovered networks, or system events change.
 */
public interface NodeListener {
    default void onItemsUpdated(List<IndexedChatItem> orderedItems, IndexedChatItem latestAdded) {
    }

    default void onPeersUpdated(List<PeerInfo> activePeers) {
    }

    default void onNetworksDiscovered(List<DiscoveredNetwork> networks) {
    }

    default void onSystemEvent(String message) {
    }
}
