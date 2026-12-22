package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

import lombok.Getter;

import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MOUNT_RETRY_DELAY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MOUNT_RETRY_TIMEOUT;

@Getter
public final class YtQueueReaderOptions implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int maxRows;

    private final long maxDataWeightBytes;

    private final Duration emptyPollBackoff;

    private final Duration mountRetryDelay;

    private final Duration mountRetryTimeout;

    private final int workerCount;

    private final int bufferCapacity;

    public YtQueueReaderOptions(
            int maxRows,
            long maxDataWeightBytes,
            Duration emptyPollBackoff,
            int workerCount,
            int bufferCapacity) {
        this(maxRows, maxDataWeightBytes, emptyPollBackoff, MOUNT_RETRY_DELAY.defaultValue(),
                MOUNT_RETRY_TIMEOUT.defaultValue(), workerCount, bufferCapacity);
    }

    public YtQueueReaderOptions(
            int maxRows,
            long maxDataWeightBytes,
            Duration emptyPollBackoff,
            Duration mountRetryDelay,
            Duration mountRetryTimeout,
            int workerCount,
            int bufferCapacity) {
        if (maxRows <= 0) {
            throw new IllegalArgumentException("maxRows must be positive");
        }
        if (maxDataWeightBytes <= 0) {
            throw new IllegalArgumentException("maxDataWeightBytes must be positive");
        }
        this.emptyPollBackoff = requirePositiveDuration(emptyPollBackoff, "emptyPollBackoff");
        this.mountRetryDelay = requirePositiveDuration(mountRetryDelay, "mountRetryDelay");
        this.mountRetryTimeout = requirePositiveDuration(mountRetryTimeout, "mountRetryTimeout");
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be positive");
        }
        if (bufferCapacity <= 0) {
            throw new IllegalArgumentException("bufferCapacity must be positive");
        }
        this.maxRows = maxRows;
        this.maxDataWeightBytes = maxDataWeightBytes;
        this.workerCount = workerCount;
        this.bufferCapacity = bufferCapacity;
    }

    private static Duration requirePositiveDuration(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        try {
            value.toNanos();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(name + " is too large", e);
        }
        return value;
    }
}
