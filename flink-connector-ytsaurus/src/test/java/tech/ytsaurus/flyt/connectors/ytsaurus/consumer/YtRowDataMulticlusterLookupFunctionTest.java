package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.util.concurrent.FixedRetryStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.LookupRowsRequest;
import tech.ytsaurus.client.rows.UnversionedRowset;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.ComplexYtPath;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.cluster.ClusterPickStrategy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.KEY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.newLookupFunction;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.rows;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.unavailable;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.LookupTestFixtures.values;

class YtRowDataMulticlusterLookupFunctionTest {

    private static final Map<String, YTsaurusClient> CLIENTS = new ConcurrentHashMap<>();

    private final YTsaurusClient first = client("first");
    private final YTsaurusClient second = client("second");
    private final StubStrategy strategy = new StubStrategy("first");

    private YtRowDataMulticlusterLookupFunction function;

    @AfterEach
    void close() throws Exception {
        if (function != null) {
            function.close();
        }
        CLIENTS.clear();
    }

    @Test
    void lookupMovesToAnotherClusterWhenTheCurrentOneIsUnavailable() throws Exception {
        when(first.lookupRows(any(LookupRowsRequest.class))).thenReturn(unavailable());
        when(second.lookupRows(any(LookupRowsRequest.class))).thenReturn(rows("b"));
        open();

        strategy.switchTo("second");
        assertThat(values(function.lookup(KEY))).containsExactly("b");
        verify(first, timeout(5_000)).close();
    }

    @Test
    void recoverableErrorDoesNotSwitchClusters() {
        when(first.lookupRows(any(LookupRowsRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("bad request")));
        open();

        strategy.switchTo("second");
        assertThatThrownBy(() -> function.lookup(KEY)).hasRootCauseMessage("bad request");
        verify(second, never()).lookupRows(any(LookupRowsRequest.class));
    }

    @Test
    void retiredClusterIsClosedAfterItsInFlightLookups() throws Exception {
        CompletableFuture<UnversionedRowset> slowResponse = new CompletableFuture<>();
        when(first.lookupRows(any(LookupRowsRequest.class))).thenReturn(slowResponse, unavailable());
        when(second.lookupRows(any(LookupRowsRequest.class))).thenReturn(rows("b"));
        open();

        CompletableFuture<Collection<RowData>> slowLookup = function.lookupAsync(KEY);
        strategy.switchTo("second");
        assertThat(values(function.lookup(GenericRowData.of(2L)))).containsExactly("b");

        verify(first, after(200).never()).close();
        slowResponse.complete(rows("a").get());
        assertThat(values(slowLookup.get())).containsExactly("a");
        verify(first, timeout(5_000)).close();
    }

    private void open() {
        function = new YtRowDataMulticlusterLookupFunction(
                strategy,
                cluster -> newLookupFunction(
                        ComplexYtPath.builder().clusterName(cluster).basePath("//home/test").tableName("table").build(),
                        CLIENTS.get(cluster),
                        new FixedRetryStrategy(0, Duration.ZERO)),
                new Configuration());
        try {
            function.open(new FunctionContext(null));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static YTsaurusClient client(String cluster) {
        YTsaurusClient client = mock(YTsaurusClient.class);
        CLIENTS.put(cluster, client);
        return client;
    }

    private static final class StubStrategy implements ClusterPickStrategy {
        private static final long serialVersionUID = 1L;

        private final Set<String> unavailable = ConcurrentHashMap.newKeySet();
        private volatile String picked;

        private StubStrategy(String picked) {
            this.picked = picked;
        }

        void switchTo(String cluster) {
            unavailable.add(picked);
            picked = cluster;
        }

        @Override
        public void open(ReadableConfig options) {
        }

        @Override
        public String pickCluster() {
            return picked;
        }

        @Override
        public boolean isAvailable(String cluster) {
            return !unavailable.contains(cluster);
        }

        @Override
        public String getName() {
            return "stub";
        }

        @Override
        public Duration getPollingPeriod() {
            return Duration.ofHours(1);
        }

        @Override
        public void close() {
        }
    }
}
