package uk.ac.qub.csc4010.chat.protocol;

/**
 * Custom middleware UDP packet types.
 */
public enum PacketType {
    JOIN_REQ,
    WELCOME,
    PEER_JOINED,
    PEER_LIST,
    SYNC_REQ,
    DATA_ITEM,
    ACK,
    HEARTBEAT,
    LEAVE,
    NET_DISCOVER_REQ,
    NET_ANNOUNCE
}
