package uk.ac.qub.csc4010.chat.protocol;

/**
 * Thrown when an incoming UDP datagram violates the protocol framing, checksum,
 * encoding, or field constraints.
 */
public final class MalformedPacketException extends Exception {
    public MalformedPacketException(String message) {
        super(message);
    }

    public MalformedPacketException(String message, Throwable cause) {
        super(message, cause);
    }
}
