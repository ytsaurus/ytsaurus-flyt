package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.initializer;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import tech.ytsaurus.client.DefaultSerializationResolver;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.GetTabletInfos;
import tech.ytsaurus.client.request.ListQueueConsumerRegistrations;
import tech.ytsaurus.client.request.ListQueueConsumerRegistrationsResult;
import tech.ytsaurus.client.request.LookupRowsRequest;
import tech.ytsaurus.client.request.PullConsumer;
import tech.ytsaurus.client.request.TabletInfo;
import tech.ytsaurus.client.rows.UnversionedRow;
import tech.ytsaurus.client.rows.UnversionedRowset;
import tech.ytsaurus.client.rows.UnversionedValue;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.core.tables.ColumnSchema;
import tech.ytsaurus.core.tables.ColumnValueType;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.rpcproxy.TRspListQueueConsumerRegistrations;
import tech.ytsaurus.yson.YsonBinaryWriter;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeMapNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.InstanceOfAssertFactories.list;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueTestFixtures.metadata;

class YTsaurusQueueConsumerOffsetInitializerTest {
    private static final String CONSUMER_PATH = "//home/test/consumer";

    private static final String QUEUE_PATH = "//home/test/queue-link";

    private static final String REGISTERED_QUEUE_PATH = "//home/test/queue";

    private static final String QUEUE_CLUSTER = "cluster-from-registration";

    @Test
    void readsStoredOffsetsUsingRegisteredQueuePathAndCachesRegistration() throws Exception {
        YTsaurusClient client = clientWithRegistration();
        UnversionedRowset firstRows = rowset(offsetRow(0L), offsetRow(23L));
        UnversionedRowset laterRows = rowset(offsetRow(17L));
        when(client.lookupRows(any(LookupRowsRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(firstRows))
                .thenReturn(CompletableFuture.completedFuture(laterRows));
        YTsaurusQueueConsumerOffsetInitializer initializer = initializer(client);

        Map<Integer, Long> offsets = initializer.getInitialOffsets(
                metadata("queue-id", 3),
                List.of(0, 2));
        Map<Integer, Long> laterOffsets = initializer.getInitialOffsets(
                metadata("queue-id", 3),
                List.of(1));
        initializer.close();

        assertThat(offsets).containsOnly(entry(0, 0L), entry(2, 23L));
        assertThat(laterOffsets).containsOnly(entry(1, 17L));
        ArgumentCaptor<ListQueueConsumerRegistrations> registrationRequest =
                ArgumentCaptor.forClass(ListQueueConsumerRegistrations.class);
        verify(client).listQueueConsumerRegistrations(registrationRequest.capture());
        assertThat(registrationRequest.getValue()).extracting("queuePath", "consumerPath")
                .containsExactly(YPath.simple(QUEUE_PATH), YPath.simple(CONSUMER_PATH));
        ArgumentCaptor<LookupRowsRequest> requests = ArgumentCaptor.forClass(LookupRowsRequest.class);
        verify(client, times(2)).lookupRows(requests.capture());
        assertLookupRequest(requests.getAllValues().get(0), List.of(0L, 2L));
        assertLookupRequest(requests.getAllValues().get(1), List.of(1L));
        verify(client, never()).pullConsumer(any(PullConsumer.class));
        verify(client, never()).close();
        verifyNoMoreInteractions(client);
    }

    @Test
    void missingConsumerRowsStartAtEarliestWithoutShiftingStoredOffsets() {
        YTsaurusClient client = clientWithRegistration();
        UnversionedRowset rows = new UnversionedRowset(
                TableSchema.builder().addValue("offset", ColumnValueType.UINT64).build(),
                Arrays.asList(null, new UnversionedRow(List.of(
                        new UnversionedValue(0, ColumnValueType.UINT64, false, 23L))), null));
        when(client.lookupRows(any(LookupRowsRequest.class))).thenReturn(
                CompletableFuture.completedFuture(rows));
        when(client.getTabletInfos(any(GetTabletInfos.class))).thenReturn(
                CompletableFuture.completedFuture(List.of(
                        new TabletInfo(100, 17, 0, List.of()),
                        new TabletInfo(200, 0, 0, List.of()))));
        YTsaurusQueueConsumerOffsetInitializer initializer = initializer(client);

        assertThat(initializer.getInitialOffsets(metadata("queue-id", 4), List.of(0, 2, 3)))
                .containsOnly(entry(0, 17L), entry(2, 23L), entry(3, 0L));
        ArgumentCaptor<GetTabletInfos> request = ArgumentCaptor.forClass(GetTabletInfos.class);
        verify(client).getTabletInfos(request.capture());
        assertThat(request.getValue()).extracting("path", "tabletIndexes")
                .containsExactly(QUEUE_PATH, List.of(0, 3));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void rejectsMissingOrAmbiguousRegistration(int registrationCount) {
        YTsaurusClient client = mock(YTsaurusClient.class);
        when(client.listQueueConsumerRegistrations(any(ListQueueConsumerRegistrations.class)))
                .thenReturn(CompletableFuture.completedFuture(registrations(registrationCount)));

        assertThatThrownBy(() -> initializer(client).getInitialOffsets(metadata("queue-id", 1), List.of(0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("registration");
        verify(client).listQueueConsumerRegistrations(any(ListQueueConsumerRegistrations.class));
        verifyNoMoreInteractions(client);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void propagatesRpcFailures(boolean failRegistrationLookup) {
        YTsaurusClient client = clientWithRegistration();
        IllegalStateException failure = new IllegalStateException("consumer unavailable");
        if (failRegistrationLookup) {
            when(client.listQueueConsumerRegistrations(any(ListQueueConsumerRegistrations.class)))
                    .thenReturn(CompletableFuture.failedFuture(failure));
        } else {
            when(client.lookupRows(any(LookupRowsRequest.class)))
                    .thenReturn(CompletableFuture.failedFuture(failure));
        }

        assertThatThrownBy(() -> initializer(client).getInitialOffsets(
                metadata("queue-id", 1),
                List.of(0)))
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("consumer unavailable");
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {-1})
    void rejectsNullAndNegativeStoredOffsets(Long offset) {
        YTsaurusClient client = clientWithRegistration();
        UnversionedRowset rows = rowset(offsetRow(offset));
        when(client.lookupRows(any(LookupRowsRequest.class))).thenReturn(
                CompletableFuture.completedFuture(rows));

        assertThatThrownBy(() -> initializer(client).getInitialOffsets(
                metadata("queue-id", 1),
                List.of(0)))
                .isInstanceOf(RuntimeException.class);
        verify(client, never()).getTabletInfos(any(GetTabletInfos.class));
    }

    @Test
    void validatesPartitionsBeforeCallingClient() {
        YTsaurusClient client = mock(YTsaurusClient.class);
        YTsaurusQueueConsumerOffsetInitializer initializer = initializer(client);

        assertThatThrownBy(() -> initializer.getInitialOffsets(
                metadata("queue-id", 1),
                List.of(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("partitionIndex");
        assertThat(initializer.getInitialOffsets(metadata("queue-id", 1), List.of())).isEmpty();
        verifyNoInteractions(client);
    }

    private static YTsaurusQueueConsumerOffsetInitializer initializer(YTsaurusClient client) {
        return new YTsaurusQueueConsumerOffsetInitializer(
                client,
                CONSUMER_PATH,
                QUEUE_PATH);
    }

    private static YTsaurusClient clientWithRegistration() {
        YTsaurusClient client = mock(YTsaurusClient.class);
        when(client.listQueueConsumerRegistrations(any(ListQueueConsumerRegistrations.class)))
                .thenReturn(CompletableFuture.completedFuture(registrations(1)));
        return client;
    }

    private static ListQueueConsumerRegistrationsResult registrations(int count) {
        TRspListQueueConsumerRegistrations.Builder response = TRspListQueueConsumerRegistrations.newBuilder();
        for (int index = 0; index < count; index++) {
            response.addRegistrations(TRspListQueueConsumerRegistrations.TQueueConsumerRegistration.newBuilder()
                    .setQueuePath(registeredPath(REGISTERED_QUEUE_PATH))
                    .setConsumerPath(registeredPath(CONSUMER_PATH))
                    .setVital(false));
        }
        return new ListQueueConsumerRegistrationsResult(response.build());
    }

    private static ByteString registeredPath(String path) {
        ByteString.Output attributes = ByteString.newOutput();
        try (YsonBinaryWriter writer = new YsonBinaryWriter(attributes)) {
            writer.onBeginAttributes();
            writer.onKeyedItem("cluster");
            writer.onString(QUEUE_CLUSTER);
            writer.onEndAttributes();
        }
        return attributes.toByteString().concat(ByteString.copyFromUtf8(path));
    }

    private static UnversionedRowset rowset(YTreeMapNode... rows) {
        UnversionedRowset rowset = mock(UnversionedRowset.class);
        when(rowset.getYTreeRows()).thenReturn(Arrays.asList(rows));
        return rowset;
    }

    private static YTreeMapNode offsetRow(Long offset) {
        return YTree.mapBuilder().key("offset").value((Object) offset).buildMap();
    }

    private static void assertLookupRequest(LookupRowsRequest request, List<Long> partitions) {
        assertThat(request.getPath()).isEqualTo(CONSUMER_PATH);
        assertThat(request.getLookupColumns()).containsExactly("offset");
        assertThat(request.getKeepMissingRows()).isTrue();
        assertThat(request.getSchema().getColumns())
                .extracting(ColumnSchema::getName, ColumnSchema::getType)
                .containsExactly(
                        tuple("queue_cluster", ColumnValueType.STRING),
                        tuple("queue_path", ColumnValueType.STRING),
                        tuple("partition_index", ColumnValueType.UINT64));
        request.convertValues(DefaultSerializationResolver.getInstance());
        assertThat(request).extracting("filters", list(UnversionedRow.class))
                .allSatisfy(row -> {
                    assertThat(row.getValues().get(0).stringValue()).isEqualTo(QUEUE_CLUSTER);
                    assertThat(row.getValues().get(1).stringValue()).isEqualTo(REGISTERED_QUEUE_PATH);
                    assertThat(row.getValues().get(2).getType()).isEqualTo(ColumnValueType.UINT64);
                })
                .extracting(row -> row.getValues().get(2).longValue())
                .containsExactlyElementsOf(partitions);
    }
}
