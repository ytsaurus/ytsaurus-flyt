package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import tech.ytsaurus.core.common.YTsaurusError;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.constants.YtErrorCodes;

public final class YtQueueErrors {
    private YtQueueErrors() {
    }

    public static boolean isTabletNotMounted(Throwable failure) {
        return matches(failure, YtErrorCodes.TABLET_NOT_MOUNTED);
    }

    public static boolean isOffsetTemporarilyUnavailable(Throwable failure) {
        // GetTabletInfos can report UnknownCell for newly created tablets before they have a cell.
        return isTabletNotMounted(failure) || matches(failure, YtErrorCodes.UNKNOWN_CELL);
    }

    private static boolean matches(Throwable failure, int code) {
        while (failure instanceof CompletionException || failure instanceof ExecutionException) {
            failure = failure.getCause();
        }
        return failure instanceof YTsaurusError && ((YTsaurusError) failure).matches(code);
    }
}
