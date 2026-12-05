package uk.ac.qub.csc4010.chat.protocol;

/**
 * Custom middleware UDP packet types.
 */
public enum PacketType {
    JOIN_REQ,
    WELCOME,
    PEER_JOINED,
    DATA_ITEM,
    ACK,
    HEARTBEAT,
    LEAVE
}
