package uk.ac.qub.csc4010.chat.net;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Configurable network fault injector for demonstrating unreliable UDP links,
 * latency/jitter, and abrupt node disconnection/isolation.
 */
public final class FailureSimulator {
    private volatile double dropRate;
    private volatile int delayMs;
    private volatile boolean linkSevered;

    private final AtomicLong droppedPackets = new AtomicLong();

    public FailureSimulator() {
        this(0.0, 0, false);
    }

    public FailureSimulator(double dropRate, int delayMs, boolean linkSevered) {
        setDropRate(dropRate);
        setDelayMs(delayMs);
        this.linkSevered = linkSevered;
    }

    public double dropRate() {
        return dropRate;
    }

    public void setDropRate(double rate) {
        if (Double.isNaN(rate) || rate < 0.0 || rate > 1.0) {
            throw new IllegalArgumentException("dropRate must be between 0.0 and 1.0");
        }
        this.dropRate = rate;
    }

    public int delayMs() {
        return delayMs;
    }

    public void setDelayMs(int delayMs) {
        if (delayMs < 0 || delayMs > 30_000) {
            throw new IllegalArgumentException("delayMs must be between 0 and 30000");
        }
        this.delayMs = delayMs;
    }

    public boolean isLinkSevered() {
        return linkSevered;
    }

    public void setLinkSevered(boolean linkSevered) {
        this.linkSevered = linkSevered;
    }

    public long droppedPacketsCount() {
        return droppedPackets.get();
    }

    /**
     * Evaluates whether a packet should be dropped under current fault settings.
     */
    public boolean shouldDropPacket() {
        if (linkSevered) {
            droppedPackets.incrementAndGet();
            return true;
        }
        double rate = this.dropRate;
        if (rate <= 0.0) {
            return false;
        }
        if (rate >= 1.0 || ThreadLocalRandom.current().nextDouble() < rate) {
            droppedPackets.incrementAndGet();
            return true;
        }
        return false;
    }

    @Override
    public String toString() {
        return String.format(
                "dropRate=%.0f%%, delayMs=%dms, linkSevered=%s, simulatedDrops=%d",
                dropRate * 100.0,
                delayMs,
                linkSevered,
                droppedPackets.get()
        );
    }
}
