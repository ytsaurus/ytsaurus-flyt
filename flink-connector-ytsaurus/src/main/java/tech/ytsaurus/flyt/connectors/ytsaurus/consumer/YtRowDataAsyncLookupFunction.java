package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;

import tech.ytsaurus.flyt.connectors.ytsaurus.YtConnectorInfo;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.utils.project.info.ProjectInfoUtils;

@Slf4j
public class YtRowDataAsyncLookupFunction extends AsyncLookupFunction {

    private final AbstractYtRowDataLookupFunction lookupFunction;

    public YtRowDataAsyncLookupFunction(AbstractYtRowDataLookupFunction lookupFunction) {
        this.lookupFunction = lookupFunction;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        lookupFunction.open(context);
        ProjectInfoUtils.registerProjectInFlinkMetrics(YtConnectorInfo.MAVEN_NAME,
                YtConnectorInfo.VERSION,
                context::getMetricGroup);
    }

    @Override
    public void close() throws Exception {
        lookupFunction.close();
    }

    @Override
    public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
        return lookupFunction.lookupAsync(keyRow);
    }
}
