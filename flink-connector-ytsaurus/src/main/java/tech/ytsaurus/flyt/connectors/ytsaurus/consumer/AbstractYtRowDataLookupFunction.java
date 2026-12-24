package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.util.ExceptionUtils;
import tech.ytsaurus.core.common.YTsaurusError;

public abstract class AbstractYtRowDataLookupFunction extends LookupFunction {

    public abstract CompletableFuture<Collection<RowData>> lookupAsync(RowData keyRow);

    @Override
    public final Collection<RowData> lookup(RowData keyRow) throws IOException {
        CompletableFuture<Collection<RowData>> rows = lookupAsync(keyRow);
        try {
            return rows.get();
        } catch (InterruptedException e) {
            rows.cancel(false);
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while looking up " + keyRow);
        } catch (ExecutionException e) {
            throw new IOException("Unable to lookup " + keyRow, e.getCause());
        }
    }

    protected static boolean isUnrecoverableYtError(Throwable error) {
        return ExceptionUtils.findThrowable(error, YTsaurusError.class)
                .map(ytError -> ytError.isUnrecoverable())
                .orElse(false);
    }
}
