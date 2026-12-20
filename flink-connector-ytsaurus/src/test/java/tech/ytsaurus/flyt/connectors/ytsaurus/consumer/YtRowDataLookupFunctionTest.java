package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;

import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.util.concurrent.FixedRetryStrategy;
import org.apache.flink.util.concurrent.RetryStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.AbstractLookupRowsRequest;
import tech.ytsaurus.client.request.LookupRowsRequest;
import tech.ytsaurus.client.rows.UnversionedRowset;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.ComplexYtPath;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.KEY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.newLookupFunction;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.rows;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.values;

class YtRowDataLookupFunctionTest {

    private static final ComplexYtPath TABLE = ComplexYtPath.builder()
            .clusterName("fake").basePath("//home/test").tableName("table").build();

    private static final ComplexYtPath PARTITIONED_TABLE = ComplexYtPath.builder()
            .clusterName("fake").basePath("//home/test").isPartitioned(true).build();

    private static final RetryStrategy NO_RETRIES = new FixedRetryStrategy(0, Duration.ZERO);

    private final YTsaurusClient client = mock(YTsaurusClient.class);

    private YtRowDataLookupFunction function;

    @AfterEach
    void close() {
        if (function != null) {
            function.close();
        }
    }

    @Test
    void asyncLookupIsCompletedByTheYtResponse() throws Exception {
        CompletableFuture<UnversionedRowset> response = new CompletableFuture<>();
        when(client.lookupRows(any(LookupRowsRequest.class))).thenReturn(response);
        YtRowDataAsyncLookupFunction asyncFunction =
                new YtRowDataAsyncLookupFunction(open(newLookupFunction(TABLE, client, NO_RETRIES)));

        CompletableFuture<Collection<RowData>> lookup = asyncFunction.asyncLookup(KEY);
        assertThat(lookup).isNotDone();

        response.complete(rows("a").get());
        assertThat(lookup).isDone();
        assertThat(values(lookup.get())).containsExactly("a");
    }

    @Test
    void syncLookupReturnsTheRows() throws Exception {
        when(client.lookupRows(any(LookupRowsRequest.class))).thenReturn(rows("a", "b"));
        open(newLookupFunction(TABLE, client, NO_RETRIES));

        assertThat(values(function.lookup(KEY))).containsExactly("a", "b");
    }

    @Test
    void transientFailureIsRetried() throws Exception {
        when(client.lookupRows(any(LookupRowsRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("transient")), rows("a"));
        open(newLookupFunction(TABLE, client, new FixedRetryStrategy(1, Duration.ZERO)));

        assertThat(values(function.lookup(KEY))).containsExactly("a");
        verify(client, times(2)).lookupRows(any(LookupRowsRequest.class));
    }

    @Test
    void failureBeyondTheRetriesPropagates() {
        when(client.lookupRows(any(LookupRowsRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("transient")));
        open(newLookupFunction(TABLE, client, new FixedRetryStrategy(2, Duration.ZERO)));

        assertThatThrownBy(() -> function.lookup(KEY))
                .isInstanceOf(IOException.class)
                .hasRootCauseMessage("transient");
        verify(client, times(3)).lookupRows(any(LookupRowsRequest.class));
    }

    @Test
    void partitionedLookupMergesThePartitions() throws Exception {
        givenPartitions("p1", "p2");
        when(client.lookupRows(any(LookupRowsRequest.class))).thenAnswer(invocation ->
                pathOf(invocation.getArgument(0)).endsWith("/p1") ? rows() : rows("a"));
        open(newLookupFunction(PARTITIONED_TABLE, client, NO_RETRIES));

        assertThat(values(function.lookup(KEY))).containsExactly("a");
    }

    @Test
    void failedPartitionReportsItsError() {
        givenPartitions("p1", "p2");
        when(client.lookupRows(any(LookupRowsRequest.class))).thenAnswer(invocation ->
                pathOf(invocation.getArgument(0)).endsWith("/p1")
                        ? CompletableFuture.failedFuture(new RuntimeException("partition is down"))
                        : rows("a"));
        open(newLookupFunction(PARTITIONED_TABLE, client, NO_RETRIES));

        assertThatThrownBy(() -> function.lookup(KEY)).hasRootCauseMessage("partition is down");
    }

    @Test
    void keyFoundInTwoPartitionsFails() {
        givenPartitions("p1", "p2");
        when(client.lookupRows(any(LookupRowsRequest.class))).thenReturn(rows("a"));
        open(newLookupFunction(PARTITIONED_TABLE, client, NO_RETRIES));

        assertThatThrownBy(() -> function.lookup(KEY))
                .hasRootCauseMessage("Duplicate key in different partitions: p1 and p2");
    }

    private void givenPartitions(String... partitions) {
        YTreeBuilder list = YTree.listBuilder();
        for (String partition : partitions) {
            list.value(partition);
        }
        when(client.listNode(anyString())).thenReturn(CompletableFuture.completedFuture(list.buildList()));
    }

    private YtRowDataLookupFunction open(YtRowDataLookupFunction lookupFunction) {
        function = lookupFunction;
        function.open(new FunctionContext(null));
        return function;
    }

    private static String pathOf(AbstractLookupRowsRequest<?, ?> request) {
        return request.getPath();
    }
}
